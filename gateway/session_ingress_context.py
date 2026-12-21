"""Process-local callback provenance; private snapshots are revalidated, not grants."""
from contextlib import contextmanager
from copy import copy
from contextvars import ContextVar
from pathlib import Path
import weakref
import hashlib
import hmac
import json
import logging

from persistence.core.errors import AuthorityRefusal

logger = logging.getLogger(__name__)

_callback: ContextVar[tuple | None] = ContextVar('native_ingress_callback', default=None)
_relay_callback: ContextVar[tuple | None] = ContextVar('relay_ingress_callback', default=None)


@contextmanager
def relay_callback(transport, event, *, arrival=None):
    # Only the authenticated WS reader installs this; wire fields cannot mint it.
    # Order both inbound events and raw forwards before any adapter await.
    from gateway.session_authority import route_order
    event._relay_arrival = next(route_order) if arrival is None else arrival
    token = _relay_callback.set((transport, event))
    try:
        yield
    finally:
        _relay_callback.reset(token)


@contextmanager
def relay_passthrough_event(transport, forward, event):
    # A passthrough frame is decoded after the reader bound its proof to the raw forward; move
    # that proof onto the decoded event. Without the reader's binding nothing is minted.
    bound = _relay_callback.get()
    if bound is None or bound[0] is not transport or bound[1] is not forward:
        yield
        return
    with relay_callback(transport, event, arrival=forward._relay_arrival):
        yield


def _relay_connector(adapter, source):
    from gateway.relay.ws_transport import WebSocketRelayTransport
    transport = getattr(adapter, '_transport', None)
    if (not isinstance(transport, WebSocketRelayTransport)
            or not transport._gateway_id or not transport._upgrade_secret
            or transport.auth_revoked or transport._closing or transport._ws is None
            or transport.descriptor_for_platform(source.platform.value) is None
            or transport._bot_id_for(source.platform.value) is None):
        raise AuthorityRefusal('permission_denied')
    identity = json.dumps([transport._url, transport._gateway_id, transport._identities],
                          sort_keys=True, separators=(',', ':'))
    connector = hmac.new(transport._upgrade_secret.encode(), identity.encode(), hashlib.sha256).hexdigest()
    return transport, connector


def _relay_seal(transport, source, provenance):
    binding = [provenance, source.to_dict(), source.is_bot]
    return hmac.new(transport._upgrade_secret.encode(),
                    json.dumps(binding, sort_keys=True, separators=(',', ':')).encode(),
                    hashlib.sha256).hexdigest()


def reseal_relay(adapter, source, provenance):
    """*provenance* bound to the stored *source* dict instead; only for a seal the caller verified."""
    from gateway.session import SessionSource
    stored = SessionSource.from_dict(source)
    stored.is_bot = source['is_bot']
    base = {key: value for key, value in provenance.items() if key != 'relay'}
    return {**base, 'relay': _relay_seal(adapter._transport, stored, base)}


def register_transport_home(runner, profile, home):
    """Called when the server creates a callback, never from event home fields."""
    homes = getattr(runner, '_native_transport_homes', None)
    if homes is None:
        homes = runner._native_transport_homes = {}
    homes[profile] = Path(home).resolve() if home is not None else None


@contextmanager
def native_callback(runner, event, transport_home, profile=None):
    if transport_home is None:
        if getattr(runner, 'session_authority', None) is not None:
            raise AuthorityRefusal('profile_mismatch')
        yield
        return
    token = _callback.set((runner, event, Path(transport_home).resolve(), profile))
    try:
        yield
    finally:
        _callback.reset(token)


def carry_callback(event, rewritten):
    """Gateway code that rebuilds a callback's event (a ``pre_gateway_dispatch`` rewrite, the
    ``/retry`` re-send) keeps the callback's provenance, but only on the source object the callback
    authenticated: a new event with a swapped source carries nothing (#139045, #139040)."""
    for bound_var in (_callback, _relay_callback):
        bound = bound_var.get()
        if bound is not None and bound[1] is event and rewritten.source is event.source:
            if bound_var is _relay_callback:
                rewritten._relay_arrival = event._relay_arrival
            bound_var.set((bound[0], rewritten, *bound[2:]))


_PREFIX_PRODUCERS = ('webhook', 'api_server', 'msgraph_webhook')


def _runtime_profile(runner, source, profile, owner_name, homes, relay):
    """The multiplexed runtime profile *source* routes to; ``_binding`` checks it is served."""
    # Same matcher as ingress stamping, ``user_id`` included: a ``user_id`` route stamps the
    # source upstream, so it must resolve here too. A route applies only to its bot_profile's
    # bot (#104933), so the receiving adapter's owner is part of the match.
    matches = [route for route in runner.config.profile_routes if route.matches(
        source.platform.value, guild_id=source.scope_id, chat_id=source.chat_id,
        thread_id=source.thread_id, parent_chat_id=source.parent_chat_id,
        adapter_profile=profile, user_id=source.user_id)]
    if source.profile and source.platform.value in _PREFIX_PRODUCERS:
        # ``/p/<profile>/`` producers address a profile explicitly on the HOST's listener; that
        # URL prefix names the profile and wins over ``profile_routes`` (webhook.py /
        # api_server.py stamp it; a bare producer source carries the routed name itself).
        return source.profile
    if matches:
        rank = max(route.specificity for route in matches)
        best = [route for route in matches if route.specificity == rank]
        if len(best) != 1:
            raise AuthorityRefusal('admission_conflict')
        return best[0].profile
    if relay and profile is None and source.profile in homes:
        # The instance's one authenticated connector (relay is process-level) routes scopes to
        # served profiles (Team Gateway); the relay seal covers ``source.profile``.
        return source.profile
    return owner_name


def _alternate_spelling_lookup(runner, platform, registries, profile):
    """Re-run the strict lookup under the platform name's other spelling (snake↔kebab).

    The assembly loop and the config key can disagree on the NAME spelling (manifest
    ``digital-employee`` vs directory ``digital_employee``) — two Platform members naming ONE
    plugin, so the strict lookup misses a live registration. Returns the alternate candidates and
    adapter when the alternate spelling holds a unique, owner-matching registration; else (None, None).
    """
    from gateway.config import Platform
    alt_value = platform.value.replace('_', '-') if '_' in platform.value else platform.value.replace('-', '_')
    # Fetch the member the registry itself is keyed under: ``Platform(alt)`` would run the
    # alias normalization and hand back the very member we just missed. ``_value2member_map_``
    # holds the live member for a spelling the assembly loop actually used (a pseudo member
    # minted from the manifest name), or None when nobody registered that spelling.
    alt_platform = Platform._value2member_map_.get(alt_value)
    if alt_platform is None:
        return None, None
    alt_candidates = [(owner, mapping.get(alt_platform)) for owner, mapping in registries]
    alt_adapter = next((a for owner, a in alt_candidates if owner == profile), None)
    if alt_adapter is None or sum(item is alt_adapter for _, item in alt_candidates) != 1:
        return None, None
    return alt_candidates, alt_adapter


def _default_table_socket_only_adapter(runner, candidates):
    """The default-table registration (candidates[0], the None-owned registry the primary handler
    serves) when it holds a credential-less instance — the socket-only plugin fallback target;
    None for credential platforms or when the default table has no registration at all."""
    default_adapter = candidates[0][1]
    if default_adapter is None:
        return None
    if runner._adapter_credential_fingerprint(default_adapter) is not None:
        return None
    return default_adapter


def _relaxed_binding(runner, platform, candidates, registries, profile, relay):
    """The two documented relaxations of the strict binding, in priority order (DPMS 569964).

    1. Platform-key name normalization (``_alternate_spelling_lookup``): the assembly loop may key
       the registry under the manifest spelling while the source carries the directory spelling.
    2. Socket-only plugin platforms (no discoverable credential) may bind through the DEFAULT table
       (candidates[0], the None-owned registry the primary handler serves) when the strict
       owner==profile + uniqueness lookup refuses — the connector pins them "by platform + owning
       profile rather than being refused as not_found", and credential-conflict detection already
       skips them.

    Returns ``(candidates, adapter, bound_profile)`` for the relaxed binding, or ``(None, None,
    None)`` to keep the strict refusal.
    """
    if relay:
        return None, None, None
    alt_candidates, alt_adapter = _alternate_spelling_lookup(runner, platform, registries, profile)
    if alt_adapter is not None:
        logger.warning(
            "[ingress-binding] %s: strict lookup missed — bound via alternate platform spelling "
            "(assembly/config name disagreement)", platform.value)
        return alt_candidates, alt_adapter, profile
    socket_only = _default_table_socket_only_adapter(runner, candidates)
    if socket_only is not None:
        logger.warning(
            "[ingress-binding] %s: strict owner==profile lookup refused (stamped=%r, registry "
            "hits=%s) — bound to the default-table registration (socket-only plugin fallback)",
            platform.value, profile,
            [(getattr(o, 'value', o), item is not None) for o, item in candidates])
        return candidates, socket_only, None
    return None, None, None


def _binding(runner, source, profile):
    registries = [(None, runner.adapters), *getattr(runner, '_profile_adapters', {}).items()]
    from gateway.config import Platform
    relay = source.delivered_via_upstream_relay is True
    platform = Platform.RELAY if relay else source.platform
    candidates = [(owner, mapping.get(platform)) for owner, mapping in registries]
    adapter = next((adapter for owner, adapter in candidates if owner == profile), None)
    bound_profile = profile
    strict_fail = adapter is None or sum(item is adapter for _, item in candidates) != 1
    if strict_fail and not relay:
        relaxed = _relaxed_binding(runner, platform, candidates, registries, profile, relay)
        if relaxed[1] is not None:
            candidates, adapter, bound_profile = relaxed
            strict_fail = False
    if strict_fail:
        logger.warning(
            "[ingress-binding] %s refused not_found: stamped transport profile=%r, "
            "registry hits=%s", source.platform.value, profile,
            [(getattr(owner, 'value', owner), 'set' if item is not None else 'missing')
             for owner, item in candidates])
        raise AuthorityRefusal('not_found')
    home = getattr(runner, '_native_transport_homes', {}).get(bound_profile)
    if home is None or not home.is_dir():
        raise AuthorityRefusal('profile_mismatch')
    runtime_home = home
    multiplex = getattr(runner.config, 'multiplex_profiles', False)
    if not multiplex and source.profile:
        raise AuthorityRefusal('profile_mismatch')
    if multiplex:
        # Only the reservation-backed server registry proves a served home. Directory
        # discovery and _resolve_profile_home_for_source's primary fallback do not.
        reserved = getattr(runner.config, '_runtime_profile_homes', None)
        if reserved is None:
            raise AuthorityRefusal('profile_mismatch')
        homes = {}
        for name, path in reserved:
            canonical = Path(path).resolve()
            if name in homes or canonical in homes.values():
                raise AuthorityRefusal('profile_mismatch')
            homes[name] = canonical
        # The primary is the reserved entry whose home IS the launch home (identity, not the
        # display name: a custom HERMES_HOME reports 'custom' while its reservation says 'default').
        from hermes_constants import get_process_hermes_home
        launch = get_process_hermes_home().resolve()
        primary = next((name for name, path in homes.items() if path == launch), None)
        if primary is None:
            raise AuthorityRefusal('profile_mismatch')
        # The fallback bound the adapter to its real owning profile; every owner/home decision
        # below must read that owner (never the stamped one), or the mismatch we just tolerated
        # re-enters as profile_mismatch. Non-fallback paths keep bound_profile == profile.
        owner_name = bound_profile or primary
        if homes.get(owner_name) != home:
            raise AuthorityRefusal('profile_mismatch')
        runtime_profile = _runtime_profile(runner, source, bound_profile, owner_name, homes, relay)
        if (source.profile or primary) != runtime_profile or runtime_profile not in homes:
            raise AuthorityRefusal('profile_mismatch')
        runtime_home = homes[runtime_profile]
        # Revoking ONE served profile (its directory removed) fails that profile only.
        if not runtime_home.is_dir():
            raise AuthorityRefusal('profile_mismatch')
    # A configured/transport home is NOT proof of a runtime DB owner: the runtime home must be
    # one this process reserved and built an authority for, never a borrowed launch DB.
    from gateway.session_authorities import authority_for_home
    authority = authority_for_home(runner, runtime_home)
    if authority is None:
        raise AuthorityRefusal('profile_mismatch')
    if relay:
        transport, connector = _relay_connector(adapter, source)
    else:
        # The connector pins "the same credential still serves this route" across a restart. A
        # plugin platform with no discoverable credential (in-memory / socket-only adapters) is
        # still one registered adapter; it binds by platform + owning profile rather than being
        # refused as not_found.
        connector = (runner._adapter_credential_fingerprint(adapter)
                     or f'adapter:{source.platform.value}:{profile or ""}')
    if connector is None:
        raise AuthorityRefusal('not_found')
    provenance = {'transport_home': str(home), 'runtime_home': str(runtime_home),
                  'platform': source.platform.value, 'connector': connector}
    if multiplex:
        provenance['transport_profile'] = bound_profile
    if relay:
        provenance['relay'] = _relay_seal(transport, source, provenance)
    return adapter, home, runtime_home, provenance


def capture_provenance(runner, event):
    context = _callback.get()
    if context is None or context[0] is not runner or context[1] is not event:
        return None
    adapter, home, _, provenance = _binding(runner, event.source, context[3])
    if event.source.delivered_via_upstream_relay:
        delivery = _relay_callback.get()
        if delivery is None or delivery[0] is not adapter._transport or delivery[1] is not event:
            raise AuthorityRefusal('permission_denied')
        owner = (adapter, context[3])
    else:
        owner = runner._transport_owner(event.source)
    if owner is None or owner[0] is not adapter:
        # Name-split fallback (DPMS 569964 现场): ``_transport_owner`` resolves the owning profile
        # by the source's platform spelling and can miss the registration the binding above just
        # proved unique under the alternate spelling. The callback's own transport ref is the
        # receiving adapter — if it IS the bound adapter, the transport identity holds and only
        # the member spelling disagreed.
        ref = getattr(event.source, "_transport_adapter_ref", None)
        if (ref() if callable(ref) else None) is not adapter:
            raise AuthorityRefusal('not_found')
    elif home != context[2]:
        raise AuthorityRefusal('not_found')
    return provenance


def restore_provenance(runner, source, provenance):
    """Resolve current owned connector/home before installing in-process auth context."""
    if not isinstance(provenance, dict):
        raise AuthorityRefusal('invalid_params')
    candidate = copy(source)
    candidate.delivered_via_upstream_relay = 'relay' in provenance
    adapter, home, runtime_home, expected = _binding(runner, candidate, provenance.get('transport_profile'))
    if provenance != expected:
        raise AuthorityRefusal('profile_mismatch')
    source.delivered_via_upstream_relay = candidate.delivered_via_upstream_relay
    source._transport_adapter_ref = weakref.ref(adapter)
    # Re-pin the identity ingress resolved: the drained turn's route records the receiving bot from it
    # (``SessionEntry.transport_profile``), so after a restart its session still answers through that bot.
    from gateway.session_identity import canonical_identity
    canonical_identity(source, runner=runner, adapter=adapter, transport_profile=provenance.get('transport_profile'))
    source._authorization_profile_home = home
    return runtime_home


async def reauthorize_roles(runner, source, provenance):
    """A role flag requests a connector check; it never supplies permission. Returns
    ``(fresh_roles, consulted)``: whether the flag stands, and whether the connector was asked."""
    if not source.role_authorized:
        return False, False
    if provenance is None or source.delivered_via_upstream_relay:
        raise AuthorityRefusal('invalid_params')
    restore_provenance(runner, source, provenance)
    adapter = runner._adapter_for_source(source)
    if runner._is_user_authorized_for_source(source, allow_adapter_delegation=False):
        return True, False  # Direct allowlist/pairing remains an independent grant.
    check = getattr(type(adapter), 'reauthorize_native_roles', None)
    if check is None:
        raise AuthorityRefusal('permission_denied')
    from gateway.profile_scope_prefetch import prepared_profile_runtime_scope
    async with prepared_profile_runtime_scope(Path(provenance['transport_home'])):
        allowed = await check(adapter, source)
    # A registry/profile/credential change during SDK I/O cannot borrow its result.
    restore_provenance(runner, source, provenance)
    if runner._adapter_for_source(source) is not adapter:
        raise AuthorityRefusal('not_found')
    if allowed is not True:
        raise AuthorityRefusal('permission_denied')
    return True, True


def callback_runner():
    context = _callback.get()
    return context[0] if context else None
