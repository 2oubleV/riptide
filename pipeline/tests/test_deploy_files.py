"""The compose files are part of the design: ports, limits and pins are checked like code."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
LOCAL = ROOT / "infra" / "docker-compose.yml"
PROD = ROOT / "deploy" / "docker-compose.prod.yml"


def services(path: Path) -> dict[str, str]:
    """Service name -> its block of text. A tiny reader, enough for these two files."""
    text = path.read_text()
    body = text.split("\nservices:\n", 1)[1]
    body = re.split(r"\n(?=[a-z])", body, maxsplit=1)[0]  # stop at the next top level key
    blocks: dict[str, str] = {}
    name = None
    for line in body.splitlines():
        match = re.fullmatch(r"  ([a-z][a-z0-9-]*):", line)
        if match:
            name = match.group(1)
            blocks[name] = ""
        elif name is not None:
            blocks[name] += line + "\n"
    return blocks


def flink_properties(path: Path) -> str:
    text = path.read_text()
    block = text.split("x-flink-properties: &flink-properties |\n", 1)[1]
    return block.split("\nservices:\n", 1)[0].strip()


def published_ports(block: str) -> list[str]:
    match = re.search(r"\n    ports:\n((?:      - .*\n)+)", "\n" + block)
    if not match:
        return []
    return [line.strip()[2:].strip('"') for line in match.group(1).splitlines()]


@pytest.mark.parametrize("path", [LOCAL, PROD], ids=["local", "prod"])
def test_every_service_has_a_memory_limit(path):
    for name, block in services(path).items():
        assert re.search(r"^    mem_limit: \d+m$", block, re.MULTILINE), f"{name} has no mem_limit"


@pytest.mark.parametrize("path", [LOCAL, PROD], ids=["local", "prod"])
def test_project_name_and_pinned_images(path):
    text = path.read_text()
    assert re.search(r"^name: riptide$", text, re.MULTILINE)
    images = re.findall(r"^\s+image: (\S+)$", text, re.MULTILINE)
    assert images
    for image in images:
        assert ":" in image, image
        assert not image.endswith(":latest"), image


def test_local_stack_fits_the_memory_budget():
    limits = {
        name: int(re.search(r"mem_limit: (\d+)m", block).group(1))
        for name, block in services(LOCAL).items()
    }
    one_shot = {"redpanda-init", "flink-submit"}
    steady = sum(value for name, value in limits.items() if name not in one_shot)
    assert steady <= 3500, limits
    # Worst moment of the start up: both one shot containers alive at once.
    assert sum(limits.values()) <= 3800, limits


def test_local_ports_are_loopback_only_and_inside_the_allowed_range():
    seen = []
    for name, block in services(LOCAL).items():
        for port in published_ports(block):
            host_ip, host_port, _container_port = port.split(":")
            assert host_ip == "127.0.0.1", f"{name}: {port} is not bound to loopback"
            assert 9200 <= int(host_port) <= 9299, f"{name}: host port {host_port}"
            seen.append(int(host_port))
    assert len(seen) == len(set(seen)) >= 4
    assert 8123 not in seen


def test_production_publishes_only_the_tls_proxy():
    blocks = services(PROD)
    exposed = {name: published_ports(block) for name, block in blocks.items()}
    assert {name for name, ports in exposed.items() if ports} == {"caddy"}
    assert exposed["caddy"] == ["80:80", "443:443", "443:443/udp"]
    for name in ("redpanda", "clickhouse", "flink-jobmanager", "gateway"):
        assert name in blocks
    # Caddy is alone with the gateway on its network: no path to the broker or the database.
    assert re.search(r"networks:\n      - edge\n", blocks["caddy"])
    assert "internal" not in blocks["caddy"]


def test_production_has_no_default_secret_and_no_developer_mode():
    text = PROD.read_text()
    assert "local-dev" not in text
    assert "--mode=dev-container" not in re.sub(r"#.*", "", text)
    assert text.count(":?set CLICKHOUSE_PASSWORD") == 1
    assert text.count(":?set CLICKHOUSE_GATEWAY_PASSWORD") == 2  # server side and gateway side
    assert ":?set CORS_ORIGIN" in text


def test_production_containers_are_unprivileged():
    for name, block in services(PROD).items():
        user = re.search(r'^    user: "(\d+):(\d+)"$', block, re.MULTILINE)
        inherited = "*python" in block or "*flink" in block  # anchors that set `user`
        assert user or inherited, f"{name} does not set a user"
        if user:
            assert user.group(1) != "0", f"{name} runs as root"
        assert "privileged: true" not in block
        assert "docker.sock" not in block
        assert "*hardening" in block or "no-new-privileges:true" in block, name
    anchors = PROD.read_text().split("\nservices:\n", 1)[0]
    assert 'user: "10001:10001"' in anchors
    assert 'user: "9999:9999"' in anchors
    assert "cap_drop:\n    - ALL" in anchors


def test_both_stacks_run_the_same_flink_configuration_and_images():
    assert flink_properties(LOCAL) == flink_properties(PROD)

    def third_party(path: Path) -> set[str]:
        images = re.findall(r"^\s+image: (\S+)$", path.read_text(), re.MULTILINE)
        return {image for image in images if not image.startswith("riptide-")}

    assert third_party(LOCAL) == third_party(PROD)


def test_env_example_lists_every_required_variable():
    required = set(re.findall(r"\$\{([A-Z_]+):\?", PROD.read_text()))
    example = (ROOT / "deploy" / ".env.example").read_text()
    declared = set(re.findall(r"^([A-Z_]+)=", example, re.MULTILINE))
    assert required == declared
    # The example must not contain a usable password.
    assert re.search(r"^CLICKHOUSE_PASSWORD=$", example, re.MULTILINE)
    assert re.search(r"^CLICKHOUSE_GATEWAY_PASSWORD=$", example, re.MULTILINE)
