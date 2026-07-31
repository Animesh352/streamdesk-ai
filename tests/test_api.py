from fastapi.testclient import TestClient

from streamdesk_ai.api import app


def test_health_reports_genai_provider():
    client = TestClient(app)
    response = client.get("/health")
    assert response.status_code == 200
    assert "genai_provider" in response.json()

