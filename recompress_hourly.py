import pandas as pd
from pathlib import Path
from datetime import datetime, timezone

def recompress_and_delete(source_dir, dest_dir, new_compression='gzip'):
    """
    Finds completed hourly Parquet files, recompresses them, and deletes the originals.
    """
    source_path = Path(source_dir)
    dest_path = Path(dest_dir)

    # Create the destination directory if it doesn't exist
    dest_path.mkdir(exist_ok=True)

    # --- Safety Check: Don't process the current hour's file ---
    current_utc_hour_str = datetime.now(timezone.utc).strftime('%Y-%m-%d_%H')
    active_file_name = f"{current_utc_hour_str}.parquet"
    print(f"Will not process the active file: {active_file_name}")

    files_to_process = [
        f for f in source_path.glob('*.parquet')
        if f.name != active_file_name
    ]

    if not files_to_process:
        print("No completed hourly files to process.")
        return

    print(f"Found {len(files_to_process)} completed files to recompress with '{new_compression}'.")

    for file in files_to_process:
        try:
            print(f"  - Processing '{file.name}'...")
            df = pd.read_parquet(file)

            # Define output path and write with new compression
            output_file = dest_path / file.name
            df.to_parquet(output_file, compression=new_compression, index=False)

            # Delete the original file to save space
            file.unlink()
            print(f"    ...Done. Deleted original file '{file.name}'")

        except Exception as e:
            print(f"    ...Failed to process {file.name}. Error: {e}")

    print("\nRecompression batch finished.")

if __name__ == '__main__':
    # Configuration for the recompression job
    ASSET = "BTC"
    SOURCE_DIRECTORY = f"{ASSET}_SNAPPY"
    DESTINATION_DIRECTORY = f"{ASSET}_GZIP"

    recompress_and_delete(SOURCE_DIRECTORY, DESTINATION_DIRECTORY, 'gzip')