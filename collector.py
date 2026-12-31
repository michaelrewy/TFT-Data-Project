import os
import requests
import json
import time
import boto3
from pathlib import Path
from dotenv import load_dotenv
from tqdm import tqdm
from collections import deque
from datetime import datetime, timezone
from boto3.exceptions import S3UploadFailedError
from botocore.exceptions import BotoCoreError, ClientError

load_dotenv("key.env")

api_key = os.getenv("RIOT_API_KEY")
base_url = "https://americas.api.riotgames.com"
headers = {"X-Riot-Token": api_key}

platform_url = "https://na1.api.riotgames.com"
challenger_url = f"{platform_url}/tft/league/v1/challenger"
grandmaster_url = f"{platform_url}/tft/league/v1/grandmaster"
master_url = f"{platform_url}/tft/league/v1/master"

request_times = deque()
existing_matches = {file.stem for file in Path("data").rglob("*.json")}


# working
def get_response_json(url):
    response = riot_get(url)
    response.raise_for_status()
    return response.json()


def wait_for_capacity():
    while True:
        now = time.monotonic()

        # Remove expired timestamps
        while request_times and now - request_times[0] >= 120:
            request_times.popleft()

        wait_time = 0

        # Respect 100 requests per 120 seconds
        if len(request_times) >= 100:
            wait_time = max(wait_time, 120 - (now - request_times[0]))

        # Respect 20 requests per second
        if len(request_times) >= 20:
            wait_time = max(wait_time, 1 - (now - request_times[-20]))

        # Wait and check capacity again
        if wait_time > 0:
            time.sleep(wait_time)
        else:
            request_times.append(now)
            return


def riot_get(url, params=None):
    while True:
        wait_for_capacity()
        response = requests.get(url, headers=headers, params=params, timeout=10)

        if response.status_code == 429:
            retry_after = int(response.headers.get("Retry-After", 120))
            print(f"Rate limit reached. Waiting {retry_after} seconds.")
            time.sleep(retry_after)
            continue

        return response


def match_count(folder):
    return sum(1 for file in Path(f"data/{folder}").iterdir() if file.is_file())


def get_account_url(username, tag):
    base_url = "https://americas.api.riotgames.com"
    return f"{base_url}/riot/account/v1/accounts/by-riot-id/{username}/{tag}"


# working
def get_puuid(account_url):
    account_data = get_response_json(account_url)
    return account_data["puuid"]


# working
def get_match_ids(puuid, game_count):
    params = {"start": 0, "count": game_count}
    matches_url = f"{base_url}/tft/match/v1/matches/by-puuid/{puuid}/ids"
    response = riot_get(matches_url, params=params)
    response.raise_for_status()
    match_ids = response.json()
    return match_ids


# working
def create_directory(folder):
    path = Path("data") / folder
    path.mkdir(parents=True, exist_ok=True)
    return path


# working
def match_exists(match_id):
    return match_id in existing_matches


# working
def write_match_data(match_id, folder):
    if match_exists(match_id):
        print(f"Skipping duplicate: {match_id}")
        return None

    match_url = f"{base_url}/tft/match/v1/matches/{match_id}"

    try:
        response = riot_get(match_url)
    except requests.exceptions.RequestException as e:
        print(match_id, e)
        return None

    if response.status_code == 200:
        match_data = response.json()
        create_directory(folder)
        with open(f"data/{folder}/{match_id}.json", "w") as file:
            json.dump(match_data, file, indent=4)

        existing_matches.add(match_id)
    else:
        print(match_id, response.status_code)

    return None


def read_match_data(file_path):
    with open(file_path, "r", encoding="utf-8") as file:
        return json.load(file)


# working
def write_matches(match_ids, folder):
    for match_id in match_ids:
        write_match_data(match_id, folder)


def run_challenger_collector(game_count=10, pause_seconds=1800):
    cycle = 0

    try:
        while True:
            cycle += 1
            print(f"\nStarting collection cycle {cycle}")

            # Collect matches from Riot
            try:
                get_challenger_matches_data(
                    challenger_url, "challenger_matches", game_count
                )

            except requests.exceptions.RequestException as e:
                if e.response is not None and e.response.status_code in (401, 403):
                    print("API authorization failed. Stopping collector.")
                    break

                print(f"Collection interrupted: {e}")

            # Upload locally saved matches to S3
            print("Uploading matches to S3...")
            failed_files = upload_matches("data/challenger_matches")

            print(f"Failed uploads: {len(failed_files)}")
            print(f"Cycle {cycle} complete")

            # Wait before starting the next cycle
            time.sleep(pause_seconds)

    except KeyboardInterrupt:
        print("Collector stopped.")


def get_challenger_matches_data(challenger_url, folder, game_count):
    challenger_data = get_response_json(challenger_url)
    puuids = []
    for entry in challenger_data["entries"]:
        puuids.append(entry["puuid"])

    for puuid in tqdm(puuids, desc="Processing players"):
        match_ids = get_match_ids(puuid, game_count)
        write_matches(match_ids, folder)


def get_grandmaster_matches_data(challenger_url, folder, game_count):
    grandmaster_data = get_response_json(challenger_url)
    puuids = []
    for entry in grandmaster_data["entries"]:
        puuids.append(entry["puuid"])

    for puuid in tqdm(puuids, desc="Processing players"):
        match_ids = get_match_ids(puuid, game_count)
        write_matches(match_ids, folder)


def get_master_matches_data(challenger_url, folder, game_count):
    master_data = get_response_json(challenger_url)
    puuids = []
    for entry in master_data["entries"]:
        puuids.append(entry["puuid"])

    for puuid in tqdm(puuids, desc="Processing players"):
        match_ids = get_match_ids(puuid, game_count)
        write_matches(match_ids, folder)


def get_match_date(match_data):
    timestamp = match_data["info"]["game_datetime"]
    return datetime.fromtimestamp(timestamp / 1000, tz=timezone.utc)


def upload_match(file_path):
    match_data = read_match_data(file_path)
    match_date = get_match_date(match_data)

    file_path = Path(file_path)
    key = f"matches/match_date={match_date:%Y-%m-%d}/{file_path.name}"

    if key in uploaded_keys:
        print(f"Skipping duplicate: {file_path.name}")
        return

    s3.upload_file(str(file_path), bucket_name, key)

    uploaded_keys.add(key)
    print(f"Uploaded: {file_path.name}")


def upload_matches(folder):
    folder = Path(folder)
    failed_files = []

    for file_path in tqdm(folder.glob("*.json"), desc="Uploading matches"):
        try:
            upload_match(file_path)
        except (S3UploadFailedError, BotoCoreError, ClientError) as e:
            print(f"Upload failed: {file_path.name}: {e}")
            failed_files.append(file_path)

    return failed_files


def upload_all_matches(folder):
    folder = Path(folder)
    file_paths = list(folder.rglob("*.json"))
    failed_files = []

    for file_path in tqdm(file_paths, desc="Uploading matches"):
        try:
            upload_match(file_path)
        except (S3UploadFailedError, BotoCoreError, ClientError) as e:
            print(f"Upload failed: {file_path.name}: {e}")
            failed_files.append(file_path)

    return failed_files


def get_uploaded_keys():
    uploaded_keys = set()
    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(Bucket=bucket_name, Prefix="matches/"):
        for object in page.get("Contents", []):
            uploaded_keys.add(object["Key"])

    return uploaded_keys


s3 = boto3.client("s3")
bucket_name = "tft-raw-data-234013060539-us-east-2-an"

uploaded_keys = get_uploaded_keys()
existing_matches.update(Path(key).stem for key in uploaded_keys)


if __name__ == "__main__":
    run_challenger_collector(game_count=10, pause_seconds=1800)
