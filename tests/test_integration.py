import socket
import urllib.request

import pytest


@pytest.mark.integration
def test_redpanda_and_minio_are_healthy():
    with socket.create_connection(("localhost", 19092), timeout=2):
        pass
    with urllib.request.urlopen("http://localhost:9000/minio/health/live", timeout=2) as response:
        assert response.status == 200
