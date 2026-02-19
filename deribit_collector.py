import asyncio
import json
import websockets
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime
from pathlib import Path
from collections import defaultdict

class IntervalAggregator:
    """A class to handle in-memory aggregation of ticker data over 15-second intervals."""
    def __init__(self):
        # self.ticks will store: {instrument_name: [(timestamp, mid, bid, ask, index), ...]}
        self.ticks = defaultdict(list)
        self.interval_duration_ms = 15 * 1000

    def update(self, ticker):
        """Stores the relevant tick data for an instrument."""
        name = ticker['instrument_name']
        bid = ticker.get('best_bid_price')
        ask = ticker.get('best_ask_price')
        index_price = ticker.get('index_price')
        timestamp = ticker['timestamp']

        if bid is None or ask is None or bid <= 0 or ask <= 0 or index_price is None:
            return

        mid_price = (bid + ask) / 2.0
        self.ticks[name].append((timestamp, mid_price, bid, ask, index_price))

    def flush(self, interval_start_timestamp):
        """Calculates final aggregates for the interval and returns the results."""
        results = []
        interval_end_timestamp = interval_start_timestamp + self.interval_duration_ms

        for name, tick_data in self.ticks.items():
            if not tick_data:
                continue

            # --- OHLC Calculation ---
            mid_prices = [t[1] for t in tick_data]
            mid_open = mid_prices[0]
            mid_high = max(mid_prices)
            mid_low = min(mid_prices)
            mid_close = mid_prices[-1]

            # --- TWAP Calculation ---
            bid_twap_numerator = 0.0
            ask_twap_numerator = 0.0
            index_price_twap_numerator = 0.0
            
            # Start with the duration from the beginning of the interval to the first tick
            first_tick_time, _, first_bid, first_ask, first_index = tick_data[0]
            initial_duration = first_tick_time - interval_start_timestamp
            
            if initial_duration > 0:
                # To be conservative, we assume the price was flat until the first tick
                # A more complex model might use the previous interval's close, but this is safer
                bid_twap_numerator += first_bid * initial_duration
                ask_twap_numerator += first_ask * initial_duration
                index_price_twap_numerator += first_index * initial_duration

            # Loop through subsequent ticks
            for i in range(len(tick_data) - 1):
                start_time, _, bid, ask, index = tick_data[i]
                end_time = tick_data[i+1][0]
                duration = end_time - start_time
                if duration > 0:
                    bid_twap_numerator += bid * duration
                    ask_twap_numerator += ask * duration
                    index_price_twap_numerator += index * duration
            
            # Add the final duration from the last tick to the end of the interval
            last_tick_time, _, last_bid, last_ask, last_index = tick_data[-1]
            final_duration = interval_end_timestamp - last_tick_time
            if final_duration > 0:
                bid_twap_numerator += last_bid * final_duration
                ask_twap_numerator += last_ask * final_duration
                index_price_twap_numerator += last_index * final_duration

            results.append({
                'timestamp': interval_end_timestamp,
                'instrument_name': name,
                'mid_open': mid_open,
                'mid_high': mid_high,
                'mid_low': mid_low,
                'mid_close': mid_close,
                'bid_twap': bid_twap_numerator / self.interval_duration_ms,
                'ask_twap': ask_twap_numerator / self.interval_duration_ms,
                'index_price_twap': index_price_twap_numerator / self.interval_duration_ms,
            })

        self.ticks.clear()
        return results


class DeribitWebsocket:
    SCHEMA = pa.schema([
        pa.field('timestamp', pa.int64()),
        pa.field('instrument_name', pa.string()),
        pa.field('mid_open', pa.float64()),
        pa.field('mid_high', pa.float64()),
        pa.field('mid_low', pa.float64()),
        pa.field('mid_close', pa.float64()),
        pa.field('bid_twap', pa.float64()),
        pa.field('ask_twap', pa.float64()),
        pa.field('index_price_twap', pa.float64()),
    ])

    def __init__(self, asset="BTC"):
        self.asset = asset
        self.ws_url = "wss://www.deribit.com/ws/api/v2"
        self.subscribed_instruments = set()
        self.parquet_writer = None
        self.current_hour_str = None
        script_dir = Path(__file__).resolve().parent
        self.directory = script_dir / f"{self.asset}_SNAPPY_15S_OHLC"
        self.directory.mkdir(parents=True, exist_ok=True)
        print(f"Saving 15s aggregated data to: {self.directory}")

        self.aggregator = IntervalAggregator()
        self.last_flush_interval = 0

    async def manage_hourly_file(self, message_timestamp):
        dt_object = datetime.utcfromtimestamp(message_timestamp / 1000)
        new_hour_str = dt_object.strftime('%Y-%m-%d_%H')
        if new_hour_str != self.current_hour_str:
            if self.parquet_writer:
                writer_to_close = self.parquet_writer
                print(f"Closing file for hour: {self.current_hour_str}...")
                await asyncio.to_thread(writer_to_close.close)
                print(f"Closed file for hour: {self.current_hour_str}")
            
            self.current_hour_str = new_hour_str
            file_path = self.directory / f"{self.current_hour_str}.parquet"
            print(f"Opening new file for hour {self.current_hour_str}: {file_path}")
            self.parquet_writer = pq.ParquetWriter(file_path, self.SCHEMA, compression='snappy')

    async def flush_interval_data(self, timestamp):
        interval_start_time = (self.last_flush_interval * 15000)
        
        aggregated_data = self.aggregator.flush(interval_start_time)

        if not aggregated_data:
            return

        print(f"Flushing {len(aggregated_data)} instrument aggregates for interval ending at {datetime.utcfromtimestamp((interval_start_time + 15000)/1000)}")
        
        await self.manage_hourly_file(interval_start_time)
        
        df = pd.DataFrame(aggregated_data)
        table = pa.Table.from_pandas(df, schema=self.SCHEMA)
        
        if self.parquet_writer:
            self.parquet_writer.write_table(table)

    async def connect(self):
        print("Connecting to WebSocket...")
        self.websocket = await websockets.connect(self.ws_url)
        await self.set_heartbeat()
        print("Connection successful.")

    async def set_heartbeat(self):
        msg = {"jsonrpc": "2.0", "id": 9098, "method": "public/set_heartbeat", "params": {"interval": 10}}
        await self.websocket.send(json.dumps(msg))

    async def get_initial_instruments(self):
        instrument_names = []
        request_id = 7617
        msg = {"jsonrpc": "2.0", "id": request_id, "method": "public/get_instruments", "params": {"currency": self.asset, "kind": "option", "expired": False}}
        await self.websocket.send(json.dumps(msg))
        while True:
            response = await self.websocket.recv()
            response_json = json.loads(response)
            if response_json.get('id') == request_id:
                if 'result' in response_json:
                    for instrument in response_json['result']:
                        if isinstance(instrument, dict): instrument_names.append(instrument['instrument_name'])
                break
        print(f"Found {len(instrument_names)} existing active instruments.")
        self.subscribed_instruments.clear()
        self.subscribed_instruments.update(instrument_names)
        return instrument_names

    async def subscribe_to_tickers(self, instrument_names):
        print(f"Subscribing to tickers for {len(instrument_names)} instruments...")
        max_channels = 200
        for i in range(0, len(instrument_names), max_channels):
            chunk = instrument_names[i:i + max_channels]
            channels = [f"ticker.{name}.agg2" for name in chunk]
            msg = {"jsonrpc": "2.0", "method": "public/subscribe", "params": {"channels": channels}}
            await self.websocket.send(json.dumps(msg))
            print(f"  - Subscribed to batch of {len(chunk)} tickers.")
            await asyncio.sleep(0.5)

    async def subscribe_instrument_updates(self):
        channel = f"instrument.state.option.{self.asset}"
        msg = {"jsonrpc": "2.0", "method": "public/subscribe", "params": {"channels": [channel]}}
        await self.websocket.send(json.dumps(msg))
        print(f"Subscribed to instrument state updates.")

    async def listen(self):
        while True:
            try:
                response = await self.websocket.recv()
                response_json = json.loads(response)
                
                if response_json.get('method') == 'subscription':
                    params = response_json.get('params', {})
                    channel, data = params.get('channel', ''), params.get('data')

                    if channel.startswith('ticker.'):
                        self.aggregator.update(data)
                        
                        current_interval = data['timestamp'] // 15000
                        if self.last_flush_interval == 0: # Initialize on first message
                            self.last_flush_interval = current_interval

                        if current_interval > self.last_flush_interval:
                            await self.flush_interval_data(data['timestamp'])
                            self.last_flush_interval = current_interval

                    elif channel.startswith('instrument.state.'):
                        instrument_name = data.get('instrument_name')
                        if instrument_name and instrument_name not in self.subscribed_instruments:
                            self.subscribed_instruments.add(instrument_name)
                            await self.subscribe_to_tickers([instrument_name])
                
                elif response_json.get('method') == 'heartbeat':
                    await self.set_heartbeat()
            except (websockets.exceptions.ConnectionClosed, websockets.exceptions.WebSocketException) as e:
                print(f"WebSocket connection issue: {e}. Attempting full reconnect sequence...")
                await self.run_setup()
            except Exception as e:
                print(f"A non-connection error occurred: {e}. Continuing to listen...")
                await asyncio.sleep(5)

    async def run_setup(self):
        while True:
            try:
                await asyncio.sleep(5)
                await self.connect()
                initial_instruments = await self.get_initial_instruments()
                await self.subscribe_to_tickers(initial_instruments)
                await self.subscribe_instrument_updates()
                print("Setup complete. Listening for data.")
                break
            except Exception as e:
                print(f"Setup failed: {e}. Retrying in 10 seconds...")
                await asyncio.sleep(10)

async def main():
    deribit_ws = DeribitWebsocket(asset="BTC")
    try:
        await deribit_ws.run_setup()
        await deribit_ws.listen()
    finally:
        if deribit_ws.parquet_writer:
            deribit_ws.parquet_writer.close()
            print("\nParquet file writer closed.")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Script interrupted by user.")