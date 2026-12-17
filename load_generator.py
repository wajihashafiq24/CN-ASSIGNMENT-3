import asyncio
import json
import time
import argparse
import statistics
import random
import csv
import uuid

HOST = "127.0.0.1"
RESULTS_FILE = "load_test_results.csv"

OPERATIONS = [
    "LOGIN",
    "GET_PAPER",
    "SAVE",
    "HEARTBEAT",
    "SUBMIT",
    "RESUME"
]


async def send_message(writer, message):
    payload = json.dumps(message).encode("utf-8")
    header = len(payload).to_bytes(4, "big")

    writer.write(header + payload)
    await writer.drain()


async def receive_message(reader):
    header = await reader.readexactly(4)
    length = int.from_bytes(header, "big")

    if length == 0 or length > 1024 * 1024:
        raise ValueError("Invalid message length")

    payload = await reader.readexactly(length)
    return json.loads(payload.decode("utf-8"))


def create_request(operation, client_id, request_number, run_id, session_token=None):
    request = {
        "request_id": f"{run_id}_client_{client_id}_request_{request_number}",
        "operation": operation,
        "student_id": f"{run_id}_student_{client_id}"
    }

    if session_token is not None:
        request["token"] = session_token

    if operation == "SAVE":
        request["seq"] = request_number
        request["question_id"] = "Q1"
        request["answer"] = "My answer"

    return request

def save_results_to_csv(records):
    with open(RESULTS_FILE, "w", newline="", encoding="utf-8") as file:
        fieldnames = [
            "run_id",
            "seed",
            "client_id",
            "student_id",
            "operation",
            "timestamp",
            "latency_ms",
            "status",
            "error"
        ]

        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

    print(f"\nDetailed results saved to {RESULTS_FILE}")


async def test_client(client_id, results, run_id, port):
    writer = None
    student_id = f"{run_id}_student_{client_id}"

    try:
        reader, writer = await asyncio.open_connection(HOST, port)
        session_token = None

        for request_number, operation in enumerate(OPERATIONS, start=1):
            request = create_request(
                operation,
                client_id,
                request_number,
                run_id,
                session_token=session_token
            )

            start = time.perf_counter()

            await send_message(writer, request)
            response = await receive_message(reader)

            latency = (time.perf_counter() - start) * 1000

            if response.get("status") == "success":
                status = "success"
                results["success"] += 1
                results["latencies"].append(latency)
                error_message = ""
                if operation == "LOGIN":
                    session_token = response.get("token") or response.get("data", {}).get("token")
            else:
                status = "failed"
                results["failed"] += 1
                error_message = str(response.get("data", ""))

            results["records"].append({
                "run_id": run_id,
                "seed": results["seed"],
                "client_id": client_id,
                "student_id": student_id,
                "operation": operation,
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                "latency_ms": round(latency, 2),
                "status": status,
                "error": error_message
            })

    except Exception as error:
        results["failed"] += 1
        results["errors"].append(str(error))

        results["records"].append({
            "run_id": run_id,
            "seed": results["seed"],
            "client_id": client_id,
            "student_id": student_id,
            "operation": "CONNECTION",
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "latency_ms": 0,
            "status": "failed",
            "error": str(error)
        })

    finally:
        if writer is not None:
            writer.close()
            await writer.wait_closed()

async def main(client_count, batch_size, seed, port):
    run_id = str(uuid.uuid4())[:8]

    results = {
        "seed": seed,
        "success": 0,
        "failed": 0,
        "latencies": [],
        "errors": [],
        "records": []
    }

    start_time = time.perf_counter()

    for start in range(1, client_count + 1, batch_size):
        end = min(start + batch_size, client_count + 1)

        tasks = [
            test_client(i, results, run_id, port)
            for i in range(start, end)
        ]

        await asyncio.gather(*tasks)

        print(f"Completed clients: {end - 1}/{client_count}")

        await asyncio.sleep(0.1)

    total_time = time.perf_counter() - start_time
    latencies = results["latencies"]

    print("\n========== LOAD TEST RESULTS ==========")
    print(f"Run ID: {run_id}")
    print(f"Random Seed: {seed}")
    print(f"Port: {port}")
    print(f"Total clients: {client_count}")
    print(f"Successful requests: {results['success']}")
    print(f"Failed requests: {results['failed']}")
    print(f"Total time: {total_time:.2f} seconds")

    if latencies:
        print(f"Average latency: {statistics.mean(latencies):.2f} ms")
        print(f"Throughput: {results['success'] / total_time:.2f} requests/sec")

        if len(latencies) >= 2:
            print(f"P95 latency: {statistics.quantiles(latencies, n=100)[94]:.2f} ms")
        else:
            print("P95 latency: Not enough samples")

    if results["errors"]:
        print("\nFirst errors:")
        for error in results["errors"][:5]:
            print(error)

    save_results_to_csv(results["records"])
    print("=======================================")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--clients", type=int, default=100)
    parser.add_argument("--batch-size", type=int, default=50)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--port", type=int, default=5001)

    args = parser.parse_args()
    random.seed(args.seed)

    if args.clients < 1:
        parser.error("Clients must be at least 1")

    if args.batch_size < 1:
        parser.error("Batch size must be at least 1")

    asyncio.run(main(args.clients, args.batch_size, args.seed, args.port))