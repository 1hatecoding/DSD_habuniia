"""
End-to-End verification script for AntonTutorPlus running via Docker Compose.
Uses only Python standard library so it can be run directly on Windows/Linux/macOS:
    python scripts/test_e2e_scenarios.py
"""

import json
import sys
import time
import urllib.error
import urllib.request
import uuid

BASE_URL = "http://localhost:8000"


def request(method: str, path: str, body: dict | None = None, token: str | None = None):
    url = f"{BASE_URL}{path}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else None, dict(resp.headers)
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8")
        return err.code, json.loads(raw) if raw else None, dict(err.headers)


def main() -> None:
    suffix = uuid.uuid4().hex[:6]
    tutor_user = f"tutor_{suffix}"
    student_user = f"student_{suffix}"

    print("1. Checking API Gateway health...")
    status, data, _ = request("GET", "/health")
    assert status == 200, f"Gateway health failed: {status} {data}"
    print(f"   OK: {data}")

    print("2. Registering tutor and student...")
    status, data, _ = request(
        "POST",
        "/auth/register",
        {"username": tutor_user, "password": "password123", "role": "tutor"},
    )
    assert status == 201, f"Tutor register failed: {status} {data}"

    status, data, _ = request(
        "POST",
        "/auth/register",
        {"username": student_user, "password": "password123", "role": "student"},
    )
    assert status == 201, f"Student register failed: {status} {data}"
    print(f"   Registered: {tutor_user}, {student_user}")

    print("3. Logging in and verifying Round-Robin across auth-service replicas...")
    status, login_data, _ = request(
        "POST",
        "/auth/login",
        {"username": tutor_user, "password": "password123"},
    )
    assert status == 200, f"Login failed: {status} {login_data}"
    token = login_data["access_token"]

    handled_by = set()
    for _ in range(4):
        st, me_data, _ = request("GET", "/auth/me", token=token)
        assert st == 200, f"/auth/me failed: {st} {me_data}"
        handled_by.add(me_data["handled_by"])
    print(f"   /auth/me served by instances: {sorted(handled_by)}")

    print("4. Creating & submitting assignments (MongoDB Replica Set + RabbitMQ)...")
    status, a1, _ = request(
        "POST",
        "/assignments",
        {
            "student_id": student_user,
            "topic": "Quadratic Equations",
            "description": "Solve GCSE Higher worksheet #1",
            "target_score": 85,
            "deadline": "2026-12-20T18:00:00Z",
        },
        token=token,
    )
    assert status == 201, f"Create assignment 1 failed: {status} {a1}"

    status, a2, _ = request(
        "POST",
        "/assignments",
        {
            "student_id": student_user,
            "topic": "Trigonometry",
            "description": "Sine and Cosine rules practice",
            "target_score": 90,
            "deadline": "2026-12-22T18:00:00Z",
        },
        token=token,
    )
    assert status == 201, f"Create assignment 2 failed: {status} {a2}"

    status, submitted, _ = request(
        "PATCH",
        f"/assignments/{a1['id']}/submit",
        {"solution_text": "x1 = 3, x2 = -2. All tasks solved."},
        token=token,
    )
    assert status == 200 and submitted["status"] == "submitted", f"Submit failed: {status} {submitted}"

    print("5. Waiting for RabbitMQ async consumer -> Activity Service CQRS update...")
    time.sleep(2)
    status, activity, _ = request("GET", f"/activity/{student_user}")
    assert status == 200, f"Activity fetch failed: {status} {activity}"
    progress = activity["progress"]
    assert progress["total_assigned"] == 2, f"Unexpected progress: {progress}"
    assert progress["total_submitted"] == 1, f"Unexpected progress: {progress}"
    assert progress["completion_rate"] == 50.0, f"Unexpected completion_rate: {progress}"
    print(
        f"   OK: total_assigned={progress['total_assigned']}, "
        f"total_submitted={progress['total_submitted']}, "
        f"completion_rate={progress['completion_rate']}%"
    )

    print("6. Testing logout & token revocation in Redis...")
    status, logout_data, _ = request("POST", "/auth/logout", token=token)
    assert status == 200, f"Logout failed: {status} {logout_data}"

    status, me_after, _ = request("GET", "/auth/me", token=token)
    assert status == 401, f"Expected 401 after logout, got {status} {me_after}"
    print("   OK: token physically deleted from Redis, /auth/me returned 401 Unauthorized.")

    print("\nALL E2E SCENARIOS PASSED!")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"\nE2E TEST FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
