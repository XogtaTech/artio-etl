"""The runtime image and its compose file keep the control plane off root and
off every interface (pyspark/setup/README.md, "The container image").

These read the files rather than build the image: building needs Docker and
the network, and what is checked here is what the files say.
"""
import re
from pathlib import Path

SETUP = Path(__file__).resolve().parents[2] / "setup"
REPO = SETUP.parents[1]


def instructions():
    lines = (SETUP / "Dockerfile").read_text().splitlines()
    return [line.split(None, 1) for line in lines if line and not line[0].isspace() and not line.startswith("#")]


def test_the_image_runs_as_a_non_root_user():
    steps = instructions()
    users = [i for i, step in enumerate(steps) if step[0] == "USER"]
    entrypoint = next(i for i, step in enumerate(steps) if step[0] == "ENTRYPOINT")
    assert users, "the image sets no USER, so it runs as root"
    last = steps[users[-1]][1].strip()
    assert users[-1] < entrypoint, "USER must come before ENTRYPOINT"
    uid = last.split(":")[0]
    assert uid.isdigit() and int(uid) != 0, "USER must be a numeric non-root uid, got " + last


def test_the_image_has_a_healthcheck():
    assert any(step[0] == "HEALTHCHECK" for step in instructions())


def test_compose_publishes_the_api_on_loopback_only():
    compose = (SETUP / "docker-compose.yml").read_text()
    ports = re.findall(r'^\s*-\s*"([^"]+)"\s*$', compose.split("ports:", 1)[1].split("healthcheck:", 1)[0], re.M)
    assert ports, "the api service publishes no port"
    for port in ports:
        assert port.startswith("127.0.0.1:"), "published on every interface: " + port


def test_the_api_role_starts_the_maintained_control_plane():
    entrypoint = (SETUP / "entrypoint.sh").read_text()
    role = entrypoint.split("  api)", 1)[1].split(";;", 1)[0]
    script = re.search(r"python3 (\S+\.py)", role).group(1)
    assert (REPO / script).is_file(), script + " does not exist"
