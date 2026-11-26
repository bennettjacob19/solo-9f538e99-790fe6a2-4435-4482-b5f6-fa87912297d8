import importlib.util
import tempfile
import unittest
from pathlib import Path

if importlib.util.find_spec("flask"):
    import app as flask_app
else:  # Allows the storage/state tests to run with only the standard library.
    flask_app = None


@unittest.skipUnless(flask_app is not None, "Flask is not installed")
class FlaskApiTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tmp.name) / "api.db")
        flask_app.app.config.update(TESTING=True, DB_PATH=self.db_path)
        self.client = flask_app.app.test_client()

    def tearDown(self):
        # Close the per-app-context database if a test left one registered.
        with flask_app.app.app_context():
            db = flask_app.g.pop("db", None)
            if db is not None:
                db.close()
        self.tmp.cleanup()

    def test_page_and_state(self):
        response = self.client.get("/")
        self.assertEqual(200, response.status_code)
        self.assertIn("大页".encode(), response.data)

        state = self.client.get("/api/state")
        self.assertEqual(200, state.status_code)
        self.assertEqual(16, len(state.json["slots"]))

    def test_http_pause_edit_failure_rollback_and_retry(self):
        response = self.client.post(
            "/api/batches",
            json={
                "target_start": 0,
                "move_quota": 1,
                "writeback_quota": 2,
                "fail_on_writeback_index": 2,
            },
        )
        self.assertEqual(201, response.status_code)
        batch_id = response.json["batch"]["id"]

        write = self.client.post(
            "/api/guest/write",
            json={"page_id": 1, "content": "HTTP-PAUSE-EDIT"},
        )
        self.assertEqual(200, write.status_code)
        self.assertEqual("hit_dirty", write.json["mode"])

        failed = self.client.post(f"/api/batches/{batch_id}/resume", json={})
        self.assertEqual(409, failed.status_code)
        self.assertEqual("rolled_back", failed.json["status"])
        self.assertTrue(failed.json["state"]["slots"][1]["dirty"])
        self.assertIn("HTTP-PAUSE-EDIT", failed.json["state"]["slots"][1]["content"])

        retried = self.client.post(
            f"/api/batches/{batch_id}/resume", json={"clear_fault": True}
        )
        self.assertEqual(200, retried.status_code)
        self.assertEqual("allocated", retried.json["batch"]["status"])
        for slot_no in range(4):
            self.assertEqual("new-vm", retried.json["state"]["slots"][slot_no]["owner"])

    def test_invalid_alignment_returns_json_error(self):
        response = self.client.post("/api/batches", json={"target_start": 7})
        self.assertEqual(400, response.status_code)
        self.assertIn("4 的倍数", response.json["error"])

    def test_pool_swap_out_read_and_overflow_http(self):
        # Swap a resident page into the pool through the JSON API.
        out = self.client.post("/api/pool/swap-out", json={"page_ids": [0]})
        self.assertEqual(200, out.status_code)
        self.assertEqual("swapped_out", out.json["mode"])
        self.assertEqual([0], out.json["page_ids"])
        self.assertGreater(out.json["pool_used_after"], 0)

        # Pool read never touches the backing disk.
        read = self.client.post("/api/guest/read", json={"page_id": 0})
        self.assertEqual("pool_hit", read.json["mode"])
        self.assertIsNone(read.json["slot_no"])
        self.assertIn("LIVE-P00", read.json["content"])

        state = self.client.get("/api/state").json
        self.assertIn(0, state["pool"]["page_ids"])
        self.assertGreaterEqual(state["pool"]["cap"], state["pool"]["used"])

        # A cap smaller than any compressed page makes a swap-out fail with
        # 409 and change nothing. (Lowering below current usage starts a
        # shrink, so reset first and set a tiny cap on an empty pool.)
        self.client.post("/api/reset")
        self.client.post("/api/pool/cap", json={"cap": 1})
        overflow = self.client.post("/api/pool/swap-out", json={"page_ids": [2]})
        self.assertEqual(409, overflow.status_code)
        self.assertIn("压缩池放不下", overflow.json["error"])
        state_after = self.client.get("/api/state").json
        self.assertEqual([], state_after["pool"]["page_ids"])

    def test_pool_shrink_pause_resume_http(self):
        # Generous cap, two pages in the pool, then lower the cap.
        self.client.post("/api/pool/cap", json={"cap": 65536})
        self.client.post("/api/pool/swap-out", json={"page_ids": [0, 2]})
        state = self.client.get("/api/state").json
        used = state["pool"]["used"]
        target = used - 70  # evicting one ~79-byte page is enough

        prepared = self.client.post("/api/pool/cap", json={"cap": target})
        self.assertEqual(200, prepared.status_code)
        self.assertFalse(prepared.json["applied"])
        shrink_id = prepared.json["shrink"]["id"]
        # Old cap stays in force while the shrink is paused.
        self.assertEqual(65536, self.client.get("/api/state").json["pool"]["cap"])

        committed = self.client.post(
            f"/api/pool/shrinks/{shrink_id}/resume", json={}
        )
        self.assertEqual(200, committed.status_code)
        self.assertTrue(committed.json["result"]["applied"])
        final = self.client.get("/api/state").json
        self.assertEqual(target, final["pool"]["cap"])
        self.assertLessEqual(final["pool"]["used"], target)

    def test_pool_ui_forms_render_and_redirect(self):
        page = self.client.get("/")
        self.assertEqual(200, page.status_code)
        self.assertIn("压缩池".encode(), page.data)

        resp = self.client.post(
            "/ui/pool/swap-out",
            data={"page_ids": "0, 2"},
            follow_redirects=True,
        )
        self.assertEqual(200, resp.status_code)
        state = self.client.get("/api/state").json
        self.assertEqual({0, 2}, set(state["pool"]["page_ids"]))


if __name__ == "__main__":
    unittest.main()
