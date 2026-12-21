"""Comprehensive dry-run suite for Centaurus Pump Automation Service.

Tests:
1. Config & Telegram module loading.
2. Offline-site simulation (no internet: unreachable MQTT & Cloud MySQL, local SQLite buffering,
   non-blocking MQTT startup, safe fallbacks for EM records, Telegram, and web alerts).
3. Full end-to-end dummy-data run of main.main() (PLC dummy data -> SQLite -> simulated sync -> clean shutdown).

Usage:
    py dry_run.py
"""

import os
import sqlite3
import tempfile
import threading
import time


def _assert(condition, message):
    if not condition:
        raise AssertionError(message)


def test_offline_site_behavior():
    print("\n=== [1/2] Running Offline-Site Simulation (No Internet) ===")
    import gvl
    import database
    import mqtt_service
    import web_service
    import main

    # Force offline / unreachable endpoints in memory without modifying config.json on disk
    orig_dummy = gvl.USE_DUMMY_DATA
    orig_mqtt = dict(gvl.mqtt_broker_details)
    orig_db = dict(gvl.cloud_db_config)
    orig_db_module = dict(database.cloud_conn_params)
    orig_retry = gvl.DB_RETRY_INTERVAL_SEC

    tmp_dir = tempfile.mkdtemp(prefix="centaurus_offline_dryrun_")
    tmp_db_path = os.path.join(tmp_dir, "offline_test.db")

    try:
        gvl.USE_DUMMY_DATA = False
        gvl.DB_RETRY_INTERVAL_SEC = 120
        gvl.mqtt_broker_details.update({
            "server_url": "127.0.0.1",
            "port": 18883,
            "user": "offline_test",
            "pass": "offline_test",
        })
        offline_db_cfg = {
            "host": "127.0.0.1",
            "port": 13306,
            "user": "offline_test",
            "password": "offline_test",
            "database": "offline_test",
        }
        gvl.cloud_db_config.update(offline_db_cfg)
        database.cloud_conn_params.update(offline_db_cfg)

        # Reset retry state for deterministic test
        with database._retry_state_lock:
            database._cloud_db_down = False
            database._last_cloud_attempt_monotonic = None

        # 1. Non-blocking MQTT connect when broker is unreachable
        stop_evt = threading.Event()
        t0 = time.monotonic()
        connected = mqtt_service.connect(stop_event=stop_evt, retry_delay=2, background=True)
        elapsed = time.monotonic() - t0
        _assert(connected is False, "Expected MQTT connect to return False when broker is unreachable")
        _assert(elapsed < 5.0, f"MQTT connect blocked too long ({elapsed:.2f}s) in offline mode")
        print(f"  [PASS] Non-blocking MQTT startup in offline mode ({elapsed:.2f}s)")

        # 2. MQTT publish while disconnected should not raise
        mqtt_service.publish("centauruspumps", '{"dry_run": true}')
        stop_evt.set()
        mqtt_service.disconnect()
        print("  [PASS] MQTT publish/disconnect handled safely while offline")

        # 3. Cloud EM query fallback when MySQL is unreachable
        em_vals = database.get_previous_em_records()
        _assert(em_vals == [0, 0, 0], f"Expected [0, 0, 0] fallback, got {em_vals}")
        print(f"  [PASS] get_previous_em_records() offline fallback returned {em_vals}")

        # 4. Local SQLite buffering + failed cloud sync preserves synced=0 records
        database.init_local_db(tmp_db_path)
        orig_local_path = database.LOCAL_SQLITE_DB_PATH
        database.LOCAL_SQLITE_DB_PATH = tmp_db_path
        try:
            sample_pumps = [{
                "item_id": "dryRunPump1",
                "name": "Dry Run Pump 1",
                "run_status": True,
                "trip_status": False,
                "DP_status": True,
                "actual_status": True,
                "auto": True,
            }]
            sample_diesel = {"item_id": "dieselPump", "parameters": {"diesellevel": 77.5}}
            ok_local = database.insert_pump_records_batch(sample_pumps, sample_diesel)
            _assert(ok_local is True, "Local SQLite batch insert failed")

            database.insert_pump_trip_alert("Dry Run Offline Alert", "warning")

            sync_ok = database.transfer_and_delete_data()
            _assert(sync_ok is False, "Expected cloud sync to return False when offline")

            stats = database.get_local_db_stats()
            _assert(stats["pumps_pending"] == 1, f"Expected 1 pending pump record, got {stats}")
            _assert(stats["fuel_pending"] == 1, f"Expected 1 pending fuel record, got {stats}")
            _assert(stats["alerts_pending"] == 1, f"Expected 1 pending alert record, got {stats}")
            _assert(not database._can_attempt_cloud_db(), "Expected retry backoff to block immediate retry")
            print(f"  [PASS] Local SQLite buffered offline records safely: {stats}")
        finally:
            database.LOCAL_SQLITE_DB_PATH = orig_local_path

        # 5. Telegram & web alerts fail gracefully without crashing
        import telegram_send_message
        _assert(
            telegram_send_message.send_to_telegram("Dry run offline telegram check") is False,
            "Expected send_to_telegram to return False without bot token",
        )
        tg_ok = main.safe_send_telegram("Dry run offline telegram check")
        _assert(tg_ok is True, "Expected safe_send_telegram to handle missing token without raising")
        blu_res = web_service.sendBluAlertforDomestic("Dry run offline Blu check")
        _assert(blu_res is None, "Expected Blu alert to return None when authkey is unconfigured")
        print("  [PASS] Telegram & Blu App alerts handled gracefully without crashing")
    finally:
        gvl.USE_DUMMY_DATA = orig_dummy
        gvl.DB_RETRY_INTERVAL_SEC = orig_retry
        gvl.mqtt_broker_details.clear()
        gvl.mqtt_broker_details.update(orig_mqtt)
        gvl.cloud_db_config.clear()
        gvl.cloud_db_config.update(orig_db)
        database.cloud_conn_params.clear()
        database.cloud_conn_params.update(orig_db_module)
        try:
            if os.path.exists(tmp_db_path):
                os.remove(tmp_db_path)
            os.rmdir(tmp_dir)
        except OSError:
            pass


def test_dummy_end_to_end():
    print("\n=== [2/2] Running Full End-to-End Dummy Data Dry Run (4s) ===")
    import gvl
    import database
    import main

    orig_table = gvl.cloud_db_tables["pumps"]
    orig_alerts_table = gvl.cloud_db_tables["alerts"]
    gvl.USE_DUMMY_DATA = True
    gvl.cloud_db_tables["pumps"] = "test_centaurus_water_pumps"
    gvl.cloud_db_tables["alerts"] = "test_centaurus_pump_alerts"
    main._stop_event.clear()

    if os.path.exists(database.DUMMY_SQLITE_DB_PATH):
        os.remove(database.DUMMY_SQLITE_DB_PATH)

    stopper = threading.Timer(4.0, main._stop_event.set)
    stopper.start()
    try:
        main.main()
    finally:
        gvl.cloud_db_tables["pumps"] = orig_table
        gvl.cloud_db_tables["alerts"] = orig_alerts_table

    _assert(os.path.exists(database.DUMMY_SQLITE_DB_PATH), "Dummy SQLite DB was not created")
    with sqlite3.connect(database.DUMMY_SQLITE_DB_PATH) as conn:
        pump_count = conn.execute("SELECT COUNT(*) FROM local_centaurus_water_pumps").fetchone()[0]
        fuel_count = conn.execute("SELECT COUNT(*) FROM local_centaurus_diesel_fuel").fetchone()[0]
        alert_count = conn.execute("SELECT COUNT(*) FROM local_centaurus_alerts").fetchone()[0]

    _assert(pump_count > 0, f"Expected dummy pump records > 0, got {pump_count}")
    _assert(fuel_count > 0, f"Expected dummy fuel records > 0, got {fuel_count}")
    print(
        f"  [PASS] End-to-end dummy run succeeded: "
        f"pumps={pump_count}, diesel_fuel={fuel_count}, alerts={alert_count} in {database.DUMMY_SQLITE_DB_PATH}"
    )


def main_dry_run():
    test_offline_site_behavior()
    test_dummy_end_to_end()
    print("\nALL DRY-RUN CHECKS PASSED SUCCESSFULLY.")


if __name__ == "__main__":
    main_dry_run()
