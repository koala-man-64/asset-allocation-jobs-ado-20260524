from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from urllib.parse import urlparse

import yaml
from asset_allocation_runtime_common.job_metadata import validate_job_metadata_tags


PLACEHOLDER_PATTERN = re.compile(r"\$\{([A-Z][A-Z0-9_]*)\}")
SECRET_VALUE_PLACEHOLDER_PATTERN = re.compile(r"^\s*value:\s*\$\{([A-Z][A-Z0-9_]*)\}\s*$")
VALUE_PLACEHOLDER_LINE_PATTERN = re.compile(r"^(?P<prefix>\s*value:\s*)\$\{(?P<name>[A-Z][A-Z0-9_]*)\}(?P<suffix>\s*)$")
DEFAULT_ENV_TEMPLATE_PATH = Path(__file__).resolve().parents[2] / ".env.template"
PUBLIC_CONTROL_PLANE_OVERRIDE_ENV = "ALLOW_PUBLIC_ASSET_ALLOCATION_API_BASE_URL"
ALLOWED_PROD_CONTROL_PLANE_HOSTS = frozenset({"asset-allocation-api", "asset-allocation-api-vnet"})
ALLOWED_PROD_CONTROL_PLANE_SUFFIXES = (".privatelink.azurecontainerapps.io",)
DEFAULT_REPOSITORY_TAGS = {
    "RESOURCE_TAG_COST_CENTER": "asset-allocation",
    "RESOURCE_TAG_WORKLOAD": "asset-allocation-jobs",
    "RESOURCE_TAG_ENVIRONMENT": "prod",
}
PROVENANCE_TAG_ENV = {
    "aa_source_sha": ("RELEASE_SOURCE_SHA", "BUILD_SOURCEVERSION"),
    "aa_image_digest": ("IMAGE_DIGEST", "JOB_IMAGE"),
    "aa_contracts_version": ("CONTRACTS_VERSION",),
    "aa_runtime_common_version": ("RUNTIME_COMMON_VERSION",),
    "aa_package_version": ("JOBS_VERSION", "PACKAGE_VERSION"),
    "aa_release_pipeline": (
        "RESOURCES_PIPELINE_JOBSRELEASE_DEFINITIONNAME",
        "RELEASE_PIPELINE_NAME",
    ),
    "aa_release_run_id": ("RESOURCES_PIPELINE_JOBSRELEASE_RUNID", "RELEASE_RUN_ID"),
    "aa_release_run_number": ("RESOURCES_PIPELINE_JOBSRELEASE_RUNNAME", "RELEASE_RUN_NUMBER"),
    "aa_deploy_pipeline": ("BUILD_DEFINITIONNAME",),
    "aa_deploy_run_id": ("BUILD_BUILDID",),
    "aa_deploy_run_number": ("BUILD_BUILDNUMBER",),
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Render deploy/job_*.yaml manifests and apply them to ACA Jobs.")
    parser.add_argument("--deploy-dir", default="deploy", help="Directory containing source job manifests.")
    parser.add_argument("--rendered-dir", required=True, help="Directory to write rendered manifests into.")
    parser.add_argument("--redacted-dir", help="Optional directory to write redacted rendered manifests into.")
    parser.add_argument("--resource-group", required=True, help="Azure resource group containing the jobs.")
    return parser.parse_args()


def parse_manifest_job_name(text: str, source: Path) -> str:
    for line in text.splitlines():
        if line.startswith("name: "):
            return line.split(":", 1)[1].strip().strip('"')
    raise SystemExit(f"Could not find a manifest name in {source}")


def render_manifest(template_text: str, environment: dict[str, str]) -> str:
    rendered_lines: list[str] = []
    for raw_line in template_text.splitlines(keepends=True):
        line = raw_line.rstrip("\r\n")
        newline = raw_line[len(line) :]
        match = VALUE_PLACEHOLDER_LINE_PATTERN.match(line)
        if match:
            value = environment.get(match.group("name"), "")
            rendered_lines.append(f'{match.group("prefix")}{json.dumps(value)}{match.group("suffix")}{newline}')
            continue
        rendered_lines.append(raw_line)

    rendered = "".join(rendered_lines)
    for key, value in environment.items():
        rendered = rendered.replace("${" + key + "}", value)
    return rendered


def _is_sensitive_env_name(name: str) -> bool:
    normalized = name.upper()
    return normalized.endswith(
        (
            "_API_KEY",
            "_CLIENT_SECRET",
            "_CONNECTION_STRING",
            "_DSN",
            "_PASSWORD",
            "_SECRET",
            "_SECRET_KEY",
            "_SCOPE",
            "_TOKEN",
        )
    )


def redact_manifest(rendered_text: str) -> str:
    payload = yaml.safe_load(rendered_text)
    if not isinstance(payload, dict):
        raise SystemExit("Rendered manifest did not render to a YAML object.")

    properties = payload.get("properties") if isinstance(payload.get("properties"), dict) else {}
    configuration = properties.get("configuration") if isinstance(properties.get("configuration"), dict) else {}
    for secret in configuration.get("secrets") or []:
        if isinstance(secret, dict) and "value" in secret:
            secret["value"] = "<redacted>"

    template = properties.get("template") if isinstance(properties.get("template"), dict) else {}
    containers = template.get("containers") if isinstance(template.get("containers"), list) else []
    for container in containers:
        if not isinstance(container, dict):
            continue
        for item in container.get("env") or []:
            if not isinstance(item, dict) or "value" not in item:
                continue
            env_name = str(item.get("name") or "")
            if _is_sensitive_env_name(env_name):
                item["value"] = "<redacted>"

    return yaml.safe_dump(payload, sort_keys=False)


def load_template_environment(template_path: Path | None = None) -> dict[str, str]:
    template_path = template_path or DEFAULT_ENV_TEMPLATE_PATH
    if not template_path.exists():
        return {}

    resolved: dict[str, str] = {}
    for raw_line in template_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        resolved[key.strip()] = value.strip()
    return resolved


def render_environment(environment: dict[str, str]) -> dict[str, str]:
    resolved = load_template_environment()
    for key, value in environment.items():
        if value:
            resolved[key] = value
            continue
        resolved.setdefault(key, value)

    for key, value in DEFAULT_REPOSITORY_TAGS.items():
        if not resolved.get(key):
            resolved[key] = value

    if not resolved.get("RESOURCE_TAG_OWNER"):
        owner = resolved.get("GITHUB_REPOSITORY_OWNER", "")
        if not owner:
            repository = resolved.get("GITHUB_REPOSITORY", "")
            owner = repository.partition("/")[0]
        resolved["RESOURCE_TAG_OWNER"] = owner or "asset-allocation"

    return resolved


def _first_env_value(environment: dict[str, str], *names: str) -> str:
    for name in names:
        value = str(environment.get(name) or "").strip()
        if value:
            return value
    return ""


def deployment_provenance_tags(environment: dict[str, str]) -> tuple[str, ...]:
    tags: list[str] = [
        "aa_repo=asset-allocation-jobs",
        f"aa_environment={_first_env_value(environment, 'RESOURCE_TAG_ENVIRONMENT') or 'prod'}",
    ]
    for tag_name, env_names in PROVENANCE_TAG_ENV.items():
        value = _first_env_value(environment, *env_names)
        if value:
            tags.append(f"{tag_name}={value}")
    return tuple(tags)


def apply_job_provenance_tags(
    *,
    job_name: str,
    resource_group: str,
    environment: dict[str, str],
) -> None:
    tags = deployment_provenance_tags(environment)
    if not any(tag.startswith("aa_source_sha=") for tag in tags):
        return
    resource_id = subprocess.check_output(
        [
            "az",
            "containerapp",
            "job",
            "show",
            "--name",
            job_name,
            "--resource-group",
            resource_group,
            "--query",
            "id",
            "-o",
            "tsv",
        ],
        text=True,
    ).strip()
    if not resource_id:
        raise SystemExit(f"{job_name}: Azure did not return a resource ID for provenance tagging.")
    subprocess.check_call(
        [
            "az",
            "tag",
            "update",
            "--resource-id",
            resource_id,
            "--operation",
            "Merge",
            "--tags",
            *tags,
            "--only-show-errors",
        ]
    )


def _is_truthy(value: str | None) -> bool:
    return str(value or "").strip().lower() in {"1", "true", "yes", "y", "on"}


def ensure_control_plane_base_url_policy(environment: dict[str, str]) -> None:
    runtime_environment = str(environment.get("RESOURCE_TAG_ENVIRONMENT") or "").strip().lower()
    if runtime_environment and runtime_environment != "prod":
        return

    base_url = str(environment.get("ASSET_ALLOCATION_API_BASE_URL") or "").strip()
    if not base_url:
        return

    if _is_truthy(environment.get(PUBLIC_CONTROL_PLANE_OVERRIDE_ENV)):
        return

    parsed = urlparse(base_url)
    host = (parsed.hostname or base_url).lower()
    if host in ALLOWED_PROD_CONTROL_PLANE_HOSTS:
        return

    if any(host.endswith(suffix) for suffix in ALLOWED_PROD_CONTROL_PLANE_SUFFIXES):
        return

    raise SystemExit(
        "ASSET_ALLOCATION_API_BASE_URL must resolve to an approved internal control-plane target for prod. "
        "Set ASSET_ALLOCATION_API_BASE_URL to http://asset-allocation-api for the same-environment restore path, "
        "or to http://asset-allocation-api-vnet after that target is deployed and reachable. Set "
        f"{PUBLIC_CONTROL_PLANE_OVERRIDE_ENV}=true only for an explicitly approved emergency rollback."
    )


def _resource_id_key(raw: str) -> str:
    return str(raw or "").strip().rstrip("/").lower()


def _base_url_host(base_url: str) -> str:
    parsed = urlparse(str(base_url or "").strip())
    return (parsed.hostname or str(base_url or "").strip()).lower()


def _is_short_aca_service_host(base_url: str) -> bool:
    host = _base_url_host(base_url)
    return bool(host) and "." not in host


def query_container_app_environment_id(*, app_name: str, resource_group: str) -> str:
    az_cli = shutil.which("az") or "az"
    command = [
        az_cli,
        "containerapp",
        "show",
        "--name",
        app_name,
        "--resource-group",
        resource_group,
        "--query",
        "properties.environmentId",
        "-o",
        "tsv",
    ]
    try:
        completed = subprocess.run(
            command,
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
    except FileNotFoundError as exc:
        raise SystemExit(
            "Azure CLI was not found while validating ASSET_ALLOCATION_API_BASE_URL. "
            "Install Azure CLI or run this workflow in the hosted deploy environment."
        ) from exc

    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout or "").strip()
        raise SystemExit(
            "ASSET_ALLOCATION_API_BASE_URL uses short ACA service name "
            f"{app_name!r}, but that container app was not found or is not readable in resource group "
            f"{resource_group!r}. Short ACA service names only resolve inside the same Container Apps "
            f"environment. Azure CLI detail: {detail or 'not provided'}"
        )

    environment_id = (completed.stdout or "").strip()
    if not environment_id:
        raise SystemExit(
            "ASSET_ALLOCATION_API_BASE_URL uses short ACA service name "
            f"{app_name!r}, but Azure did not return a Container Apps environment ID for that app."
        )
    return environment_id


def ensure_short_control_plane_target_in_job_environment(
    *,
    environment: dict[str, str],
    resource_group: str,
) -> None:
    base_url = str(environment.get("ASSET_ALLOCATION_API_BASE_URL") or "").strip()
    job_environment_id = str(environment.get("CONTAINER_APPS_ENVIRONMENT_ID") or "").strip()
    if not (base_url and job_environment_id and _is_short_aca_service_host(base_url)):
        return

    app_name = _base_url_host(base_url)
    app_environment_id = query_container_app_environment_id(app_name=app_name, resource_group=resource_group)
    if _resource_id_key(app_environment_id) == _resource_id_key(job_environment_id):
        return

    raise SystemExit(
        "ASSET_ALLOCATION_API_BASE_URL uses short ACA service name "
        f"{app_name!r}, but that app is in Container Apps environment {app_environment_id!r} while jobs "
        f"are being rendered for {job_environment_id!r}. Short ACA service names only resolve inside the "
        "same Container Apps environment. Deploy the control-plane app into the jobs environment and point "
        "ASSET_ALLOCATION_API_BASE_URL/JOB_STARTUP_API_CONTAINER_APPS at that app name, or use an approved "
        "reachable FQDN rollback path."
    )


def unresolved_placeholders(text: str) -> list[str]:
    return sorted({match.group(1) for match in PLACEHOLDER_PATTERN.finditer(text)})


def required_secret_variables(template_text: str) -> tuple[str, ...]:
    required: list[str] = []
    in_secrets_block = False
    secrets_indent = 0

    for line in template_text.splitlines():
        stripped = line.strip()
        indent = len(line) - len(line.lstrip(" "))

        if stripped == "secrets:":
            in_secrets_block = True
            secrets_indent = indent
            continue

        if in_secrets_block and stripped and indent <= secrets_indent and not line.lstrip().startswith("- "):
            in_secrets_block = False

        if not in_secrets_block:
            continue

        match = SECRET_VALUE_PLACEHOLDER_PATTERN.match(line)
        if match:
            required.append(match.group(1))

    return tuple(dict.fromkeys(required))


def ensure_manifest_fully_rendered(*, manifest_path: Path, rendered_text: str) -> None:
    unresolved = unresolved_placeholders(rendered_text)
    if not unresolved:
        return
    missing = ", ".join(unresolved)
    raise SystemExit(
        f"Manifest {manifest_path} still contains unresolved template variables: {missing}. "
        "Export them in the deploy environment before applying manifests."
    )


def ensure_manifest_metadata_valid(*, manifest_path: Path, rendered_text: str) -> None:
    payload = yaml.safe_load(rendered_text)
    if not isinstance(payload, dict):
        raise SystemExit(f"Manifest {manifest_path} did not render to a YAML object.")
    job_name = str(payload.get("name") or "").strip()
    tags = payload.get("tags") if isinstance(payload.get("tags"), dict) else {}
    try:
        validate_job_metadata_tags(job_name, tags)
    except ValueError as exc:
        raise SystemExit(f"Manifest {manifest_path} has invalid job metadata tags: {exc}") from exc


def ensure_required_secrets_present(
    *,
    manifest_path: Path,
    template_text: str,
    environment: dict[str, str],
) -> None:
    missing = [
        name
        for name in required_secret_variables(template_text)
        if not str(environment.get(name) or "").strip()
    ]
    if not missing:
        return
    missing_names = ", ".join(missing)
    raise SystemExit(
        f"Manifest {manifest_path} has secret variables resolved to empty values: {missing_names}. "
        "Export them in the deploy environment before applying manifests."
    )


def manifest_exists(*, job_name: str, resource_group: str) -> bool:
    completed = subprocess.run(
        [
            "az",
            "containerapp",
            "job",
            "show",
            "--name",
            job_name,
            "--resource-group",
            resource_group,
        ],
        check=False,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return completed.returncode == 0


def _normalize_resource_id(value: str) -> str:
    return str(value or "").strip().rstrip("/").lower()


def user_assigned_identity_ids(payload: dict[str, object]) -> tuple[str, ...]:
    identity = payload.get("identity") if isinstance(payload.get("identity"), dict) else {}
    user_assigned = identity.get("userAssignedIdentities") if isinstance(identity, dict) else {}
    if not isinstance(user_assigned, dict):
        return ()

    identity_ids: list[str] = []
    seen: set[str] = set()
    for raw_id in user_assigned:
        identity_id = str(raw_id or "").strip()
        normalized = _normalize_resource_id(identity_id)
        if not identity_id or normalized in seen:
            continue
        identity_ids.append(identity_id)
        seen.add(normalized)
    return tuple(identity_ids)


def _configuration(payload: dict[str, object]) -> dict[str, object]:
    properties = payload.get("properties") if isinstance(payload.get("properties"), dict) else {}
    configuration = properties.get("configuration") if isinstance(properties, dict) else {}
    return configuration if isinstance(configuration, dict) else {}


def _trigger_config(configuration: dict[str, object], trigger_type: str) -> dict[str, object]:
    key_by_trigger = {
        "event": "eventTriggerConfig",
        "manual": "manualTriggerConfig",
        "schedule": "scheduleTriggerConfig",
    }
    key = key_by_trigger.get(trigger_type.strip().lower())
    value = configuration.get(key) if key else None
    return value if isinstance(value, dict) else {}


def _append_cli_value(command: list[str], flag: str, value: object) -> None:
    if value is None:
        return
    text = str(value).strip()
    if text:
        command.extend([flag, text])


def reassert_job_runtime_settings(
    *,
    job_name: str,
    resource_group: str,
    rendered_payload: dict[str, object],
) -> None:
    configuration = _configuration(rendered_payload)
    trigger_type = str(configuration.get("triggerType") or "").strip()
    if trigger_type.lower() != "schedule":
        return

    command = [
        "az",
        "containerapp",
        "job",
        "update",
        "--name",
        job_name,
        "--resource-group",
        resource_group,
    ]
    _append_cli_value(command, "--replica-retry-limit", configuration.get("replicaRetryLimit"))
    _append_cli_value(command, "--replica-timeout", configuration.get("replicaTimeout"))

    trigger_config = _trigger_config(configuration, trigger_type)
    cron_expression = str(trigger_config.get("cronExpression") or "").strip()
    if not cron_expression:
        raise SystemExit(f"{job_name}: scheduled job manifest is missing scheduleTriggerConfig.cronExpression.")
    command.extend(["--cron-expression", cron_expression])

    _append_cli_value(command, "--parallelism", trigger_config.get("parallelism"))
    _append_cli_value(command, "--replica-completion-count", trigger_config.get("replicaCompletionCount"))
    command.append("--only-show-errors")
    subprocess.check_call(command)


def ensure_job_user_assigned_identities(
    *,
    job_name: str,
    resource_group: str,
    identity_resource_ids: tuple[str, ...],
) -> None:
    if not identity_resource_ids:
        return

    subprocess.check_call(
        [
            "az",
            "containerapp",
            "job",
            "identity",
            "assign",
            "--name",
            job_name,
            "--resource-group",
            resource_group,
            "--user-assigned",
            *identity_resource_ids,
            "--only-show-errors",
        ]
    )
    output = subprocess.check_output(
        [
            "az",
            "containerapp",
            "job",
            "show",
            "--name",
            job_name,
            "--resource-group",
            resource_group,
            "-o",
            "json",
        ],
        text=True,
    )
    live = json.loads(output)
    if not isinstance(live, dict):
        raise SystemExit(f"Azure returned a non-object payload while verifying identities for {job_name}.")

    live_identity_ids = {
        _normalize_resource_id(identity_id)
        for identity_id in user_assigned_identity_ids(live)
    }
    missing = [
        identity_id
        for identity_id in identity_resource_ids
        if _normalize_resource_id(identity_id) not in live_identity_ids
    ]
    if not missing:
        return

    missing_text = ", ".join(missing)
    raise SystemExit(
        f"{job_name}: missing user-assigned identity after deploy: {missing_text}. "
        "The job must keep both its ACR pull identity and runtime API identity attached."
    )


def render_and_apply_manifests(
    *,
    deploy_dir: Path,
    rendered_dir: Path,
    resource_group: str,
    environment: dict[str, str],
    redacted_dir: Path | None = None,
) -> None:
    resolved_environment = render_environment(environment)
    ensure_control_plane_base_url_policy(resolved_environment)
    ensure_short_control_plane_target_in_job_environment(
        environment=resolved_environment,
        resource_group=resource_group,
    )
    rendered_dir.mkdir(parents=True, exist_ok=True)
    if redacted_dir is not None:
        redacted_dir.mkdir(parents=True, exist_ok=True)
    for manifest in sorted(deploy_dir.glob("job_*.yaml")):
        template_text = manifest.read_text(encoding="utf-8")
        ensure_required_secrets_present(
            manifest_path=manifest,
            template_text=template_text,
            environment=resolved_environment,
        )
        rendered = render_manifest(template_text, resolved_environment)
        ensure_manifest_fully_rendered(manifest_path=manifest, rendered_text=rendered)
        ensure_manifest_metadata_valid(manifest_path=manifest, rendered_text=rendered)
        rendered_payload = yaml.safe_load(rendered)
        if not isinstance(rendered_payload, dict):
            raise SystemExit(f"Manifest {manifest} did not render to a YAML object.")
        rendered_path = rendered_dir / manifest.name
        rendered_path.write_text(rendered, encoding="utf-8")
        if redacted_dir is not None:
            (redacted_dir / manifest.name).write_text(redact_manifest(rendered), encoding="utf-8")

        job_name = parse_manifest_job_name(rendered, manifest)
        verb = "update" if manifest_exists(job_name=job_name, resource_group=resource_group) else "create"
        subprocess.check_call(
            [
                "az",
                "containerapp",
                "job",
                verb,
                "--name",
                job_name,
                "--resource-group",
                resource_group,
                "--yaml",
                str(rendered_path),
            ]
        )
        reassert_job_runtime_settings(
            job_name=job_name,
            resource_group=resource_group,
            rendered_payload=rendered_payload,
        )
        ensure_job_user_assigned_identities(
            job_name=job_name,
            resource_group=resource_group,
            identity_resource_ids=user_assigned_identity_ids(rendered_payload),
        )
        apply_job_provenance_tags(
            job_name=job_name,
            resource_group=resource_group,
            environment=resolved_environment,
        )


def main() -> None:
    args = parse_args()
    render_and_apply_manifests(
        deploy_dir=Path(args.deploy_dir),
        rendered_dir=Path(args.rendered_dir),
        redacted_dir=Path(args.redacted_dir) if args.redacted_dir else None,
        resource_group=args.resource_group,
        environment=dict(os.environ),
    )


if __name__ == "__main__":
    main()
