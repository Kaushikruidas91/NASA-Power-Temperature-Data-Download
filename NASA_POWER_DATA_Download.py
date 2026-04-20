import os
import time
import json
import requests
import threading
from datetime import datetime
import pandas as pd
from multiprocessing.dummy import Pool as ThreadPool  

#insert the file path
input_csv = "C:/AgriWork/CHF Work Wheat/Wheat Strata code Work/NASA_POWER_Temperature_data_Gowtham/REMAINING_points_for_temp_4dist.csv"
output_dir = r"C:/AgriWork/CHF Work Wheat/Wheat Strata code Work/NASA_POWER_Temperature_data_Gowtham/"
output_file = os.path.join(output_dir, "2023_temp_remaining4_dist.csv")
failed_log = os.path.join(output_dir, "Failed_Locations.csv")

start_date = '20231101'
end_date = '20240331'

base_url = (
    "https://power.larc.nasa.gov/api/temporal/daily/point?"
    "parameters=T2M_MAX,T2M_MIN&community=RE&longitude={longitude}"
    "&latitude={latitude}&start={start_date}&end={end_date}&format=JSON"
)


df = pd.read_csv(input_csv)
args_list = list(zip(df['ycoord'], df['xcoord'], df['GPCODE']))


failed_locations = []
lock = threading.Lock()


def download_data_with_retry(args, retries=3, delay=2):
    latitude, longitude, gpcode = args
    attempt = 0

    while attempt < retries:
        try:
            start = time.time()
            url = base_url.format(latitude=latitude, longitude=longitude,
                                  start_date=start_date, end_date=end_date)
            response = requests.get(url=url, verify=True, timeout=30.0)

            if response.status_code == 429:
                print(f"Rate limited for ({latitude}, {longitude}). Retrying in {delay}s...")
                time.sleep(delay)
                attempt += 1
                delay *= 2
                continue

            if response.status_code != 200:
                print(f"Error {response.status_code} for ({latitude}, {longitude})")
                break

            elapsed = time.time() - start
            if elapsed > 3:
                print(f"Slow download ({latitude}, {longitude}) — {round(elapsed, 2)}s")

            content = response.json()
            max_temps = content['properties']['parameter']['T2M_MAX']
            min_temps = content['properties']['parameter']['T2M_MIN']
            lat = content['geometry']['coordinates'][1]
            lon = content['geometry']['coordinates'][0]

            data = []
            for date in max_temps:
                if date in min_temps:
                    dt = datetime.strptime(date, '%Y%m%d')
                    data.append({
                        'Date': dt.strftime('%d-%m-%Y'),
                        'GPCODE': gpcode,
                        'LAT': lat,
                        'LON': lon,
                        'T2M_MAX': max_temps[date],
                        'T2M_MIN': min_temps[date]
                    })

            print(f"Done: ({lat}, {lon})")
            return pd.DataFrame(data)

        except Exception as e:
            print(f"Exception for ({latitude}, {longitude}) on attempt {attempt+1}: {e}")
            attempt += 1
            time.sleep(delay)
            delay *= 2

    print(f"Failed after {retries} attempts: ({latitude}, {longitude})")
    with lock:
        failed_locations.append((latitude, longitude))
    return pd.DataFrame()


def split_batches(lst, batch_size):
    for i in range(0, len(lst), batch_size):
        yield lst[i:i + batch_size]


def main():
    start_time = time.time()
    combined_df = pd.DataFrame()

    batch_size = 100
    thread_count = 5
    batches = list(split_batches(args_list, batch_size))

    print(f"Total batches: {len(batches)} (Batch size = {batch_size}, Threads = {thread_count})")

    for idx, batch in enumerate(batches):
        print(f"\nProcessing batch {idx + 1}/{len(batches)}...")
        pool = ThreadPool(thread_count)
        results = pool.imap_unordered(download_data_with_retry, batch)

        for result in results:
            if not result.empty:
                combined_df = pd.concat([combined_df, result], ignore_index=True)

        pool.close()
        pool.join()

        print(f" Batch {idx + 1} completed.")
        time.sleep(10)  

    combined_df.reset_index(inplace=True)
    combined_df.rename(columns={'index': 'INDEX'}, inplace=True)
    combined_df.index = range(1, len(combined_df) + 1)

    combined_df.to_csv(output_file, index=False)
    print(f"\n All data saved to: {output_file}")
    print(f"Total time: {round(time.time() - start_time, 2)} seconds")

    if failed_locations:
        pd.DataFrame(failed_locations, columns=['LAT', 'LON']).to_csv(failed_log, index=False)
        print(f"Failed locations saved to: {failed_log}")
    else:
        print("No failed locations!")


if __name__ == '__main__':
    main()