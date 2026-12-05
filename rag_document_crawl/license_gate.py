from __future__ import annotations
from dataclasses import dataclass
from .artifact_contracts import validate_license_manifest

_ALLOWED = {'store_text','clean_text','chunk','embed','store_vector','cite_source','display_excerpt'}
@dataclass(frozen=True)
class GateDecision:
    allowed: bool
    operation: str
    reason: str

def check_operation(manifest: dict, operation: str, source_name: str | None = None) -> GateDecision:
    if operation not in _ALLOWED:
        return GateDecision(False, operation, 'unknown_operation')
    manifest_errors = validate_license_manifest(manifest) if manifest.get('schema_version') else []
    if manifest_errors:
        return GateDecision(False, operation, 'invalid_license_manifest:' + ','.join(manifest_errors))
    if manifest.get('license_status', '').lower() != 'approved':
        return GateDecision(False, operation, 'license_status_not_approved')
    domains = set(manifest.get('approved_domains') or [])
    if source_name and source_name not in domains:
        return GateDecision(False, operation, 'source_domain_not_approved')
    permitted = manifest.get('permitted_operations') or {}
    if permitted.get(operation) is not True:
        return GateDecision(False, operation, 'operation_not_permitted')
    return GateDecision(True, operation, 'explicit_license_approval')

def assert_pilot_allowed(manifest: dict, operation: str) -> GateDecision:
    decision = check_operation(manifest, operation)
    if decision.allowed:
        return decision
    if manifest.get('pilot_only') is True and operation == 'chunk':
        return GateDecision(True, operation, 'quarantine_pilot_only_no_active_promotion')
    return decision
