# Zero-code Kafka probe

This is an experiment by the fork owner, not part of the official workshop. It uses test-only hooks to count Kafka deliveries, model calls, tool calls, and AI service invocations in Section 3, Step 04. Nothing under Step 04's `src/main` changes.

## Run it

Use Java 21, Maven 3.9, and a running Docker engine (Docker Desktop is fine). From the repository root, run (plain Maven, no shell script; verified on Windows 11, not yet on Linux or macOS):

```text
mvn -B -ntp -f zero-code-probe/pom.xml -Pzero-code-probe clean install
```

Maven builds and installs the included probe before running the three cases separately. No probe needs to be pre-installed. The tests use disposable Kafka containers and a local model stub with a dummy key; no API key or external model is needed. The ordinary Step 04 build, without the profile, still runs only the workshop tests.

## Expected results

The counts are totals per case, including both app boots in each restart case. Report names below are relative to `section-3/step-04/target/`; a rerun replaces them.

| Case | `flow-in` deliveries | Model calls | Tool calls | AI service invocations | Result | JSON report |
|---|---:|---:|---:|---:|---|---|
| Single request | 1 | 13 | 3 | 10 | HTTP 200 `awaiting_approval` | `probe-report.json` |
| Restart, unassisted | 2 | 13 | 3 | 10 | The same partition and offset are redelivered. Boot 2 rejects the request before any model call with `Unknown or duplicate planning request`. The status endpoint returns HTTP 404 `unknown_trip`, but Kafka still holds the original `flow-out` result. | `probe-redelivery-control.json` |
| Restart, assisted | 2 | 26 | 6 | 20 | The test restores the original pending registration, so the same record runs the workflow again and Kafka holds two `flow-out` results. | `probe-redelivery-report.json` |

Trimmed example from `probe-report.json`:

```json
{
  "status": "awaiting_approval",
  "counts": {
    "deliveries": 1,
    "modelCalls": 13,
    "toolCalls": 3,
    "aiServicesStarted": 10,
    "aiServicesCompleted": 10
  }
}
```

## Step 05: restart with persistence

Step 05 adds PostgreSQL persistence. The same restart check runs against it with one disposable Kafka broker and one PostgreSQL database kept across both boots. Nothing under Step 05's `src/main` changes. Run the command above first, because it installs the probe. Then run:

```text
mvn -B -ntp -f section-3/step-05/pom.xml -Pzero-code-probe clean verify
```

| Case | `flow-in` deliveries | Model calls | Tool calls | AI service invocations | Result | JSON report |
|---|---:|---:|---:|---:|---|---|
| Restart, unassisted | 2 | 13 | 3 | 10 | The same partition and offset are redelivered. Boot 2 rejects the duplicate before any model call. The original trip stays reachable as HTTP 200 `awaiting_approval`, and approving it after the restart reaches `confirmed`. | `section-3/step-05/target/probe-persistent-redelivery.json` |

The counts cover planning and the replay. The approval adds a third `flow-in` delivery at offset 1, with no model, tool, or AI service calls. This passed in 3 of 3 runs on Windows 11. The test uses an orderly shutdown and disables input commits on purpose. It does not cover abrupt crashes, concurrent trips, or a database outage.

## Limits

The in-process hooks don't observe direct HTTP or database effects outside the instrumented tools, and an acknowledgment callback doesn't prove a broker commit. The restart tests disable input offset commits to force redelivery; that is not a claim about production restart behavior. Each case isolates one trip, and both the observed channel name (`flow-in`) and the stub responses are specific to this app. The Step 04 cases send no approval; the Step 05 case sends one approval after the replay window.
