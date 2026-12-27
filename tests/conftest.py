import socket
import subprocess
from collections.abc import Iterator

import pytest
from hypothesis import settings

# On CI, Hypothesis runs the same examples each time unless this is chosen
settings.register_profile("nightly", max_examples=10_000, derandomize=False)


@pytest.fixture(scope="session")
def port(tmp_path_factory: pytest.TempPathFactory) -> Iterator[int]:
    """The port of a Redis server"""
    with socket.create_server(("127.0.0.1", 0)) as s:
        port = s.getsockname()[1]
    command = f"redis-server --bind 127.0.0.1 --port {port} --dir".split()
    with subprocess.Popen(
        [*command, str(tmp_path_factory.mktemp("redis")), "--save", ""],
        stdout=subprocess.PIPE,
        text=True,
    ) as process:
        try:
            assert process.stdout
            assert any("Ready to accept" in line for line in process.stdout)
            yield port
        finally:
            process.terminate()
