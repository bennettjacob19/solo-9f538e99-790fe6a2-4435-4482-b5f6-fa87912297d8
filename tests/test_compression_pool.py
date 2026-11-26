import os
import random
import tempfile
import unittest

import sim_core as sim


# Long, low-redundancy body (deterministic): raw 400 bytes -> zlib ~345 bytes.
# A tight pool cap therefore forces the migrate/swap rewrite paths instead of
# "stay in pool".
def _incompressible() -> str:
    rng = random.Random(42)
    alphabet = (
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!@#$%^&*"
    )
    return "".join(rng.choice(alphabet) for _ in range(400))


INCOMPRESSIBLE = _incompressible()


def pool_rows(conn):
    return {
        row["page_id"]: dict(row)
        for row in conn.execute("SELECT * FROM pool_pages")
    }


class CompressionPoolTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "pool.db")
        self.conn = sim.connect(self.db_path)
        sim.init_db(self.conn)

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def slot(self, no):
        return dict(self.conn.execute(
            "SELECT * FROM slots WHERE slot_no=?", (no,)
        ).fetchone())

    def disk(self, pid):
        return dict(self.conn.execute(
            "SELECT * FROM disk_pages WHERE page_id=?", (pid,)
        ).fetchone())

    def cap_and_used(self):
        return sim.get_pool_cap(self.conn), sim.get_pool_used(self.conn)

    # ------------------------------------------------------------------ swap

    def test_swap_out_frees_slot_only_after_compressed_copy_stored(self):
        cap, used = self.cap_and_used()
        self.assertEqual(sim.DEFAULT_POOL_CAP, cap)
        self.assertEqual(0, used)

        result = sim.swap_out_pages(self.conn, [0])
        self.assertEqual("swapped_out", result["mode"])
        # Resident slot 0 is now free.
        self.assertIsNone(self.slot(0)["owner"])
        pool = pool_rows(self.conn)
        self.assertIn(0, pool)
        # Lossless round-trip and compressed-byte accounting.
        self.assertEqual(
            self.disk(0)["content"] is None, False  # disk row still exists
        )
        body = sim.decompress_body(pool[0]["compressed"])
        self.assertIn("LIVE-P00", body)
        self.assertEqual(pool[0]["compressed_len"], result["swapped"][0]["compressed_len"])
        _, used_after = self.cap_and_used()
        self.assertEqual(pool[0]["compressed_len"], used_after)
        # Disk content is untouched: pool pages never write back.
        self.assertEqual(0, self.disk(0)["write_count"])

    def test_swap_out_batch_is_all_or_nothing_on_overflow(self):
        # A cap so small that even the first page cannot fit.
        sim.set_pool_cap(self.conn, 1)
        with self.assertRaises(sim.PoolOverflow):
            sim.swap_out_pages(self.conn, [0, 2])
        # Nothing changed: bodies and occupancy stay as they were.
        self.assertEqual(0, sim.get_pool_used(self.conn))
        self.assertEqual(0, self.slot(0)["page_id"])
        self.assertEqual(2, self.slot(2)["page_id"])
        self.assertEqual(pool_rows(self.conn), {})

    def test_swap_out_rejects_non_resident_and_duplicate(self):
        sim.swap_out_pages(self.conn, [0])
        with self.assertRaises(sim.ValidationError):
            sim.swap_out_pages(self.conn, [0])  # already in pool
        # Page 14 has no resident slot (uncached disk page).
        with self.assertRaises(sim.ConflictError):
            sim.swap_out_pages(self.conn, [14])

    # ------------------------------------------------------------- guest I/O

    def test_pool_read_does_not_touch_disk(self):
        original_disk = self.disk(0)["content"]
        sim.swap_out_pages(self.conn, [0])
        read = sim.guest_read(self.conn, 0)
        self.assertEqual("pool_hit", read["mode"])
        self.assertIsNone(read["slot_no"])
        self.assertIn("LIVE-P00", read["content"])
        # No cache slot rebuilt and disk unchanged.
        self.assertIsNone(self.slot(0)["owner"])
        self.assertEqual(original_disk, self.disk(0)["content"])
        self.assertEqual(0, self.disk(0)["write_count"])

    def test_other_misses_still_use_outside_free_slots_then_direct_disk(self):
        sim.swap_out_pages(self.conn, [0])  # frees slot 0 (inside target area)
        # Active target 0..3 protects slot 0; the miss must use slot 15.
        sim.create_batch(self.conn, 0, 1, 1)
        miss = sim.guest_read(self.conn, 14)
        self.assertEqual("miss_recached", miss["mode"])
        self.assertEqual(15, miss["slot_no"])
        direct = sim.guest_read(self.conn, 15)
        self.assertEqual("direct_disk", direct["mode"])
        direct_write = sim.guest_write(self.conn, 16, "DIRECT")
        self.assertEqual("direct_disk_write", direct_write["mode"])
        self.assertIn("DIRECT", self.disk(16)["content"])

    def test_rewrite_pool_page_strategy1_stays_in_pool(self):
        sim.swap_out_pages(self.conn, [0])
        cap, used_before = self.cap_and_used()
        # Compressible rewrite keeps the new body inside the same cap.
        new_body = "NEW-P00 " + "KEEP-IN-POOL " * 30
        result = sim.guest_write(self.conn, 0, new_body)
        self.assertEqual("pool_rewrite_in_pool", result["mode"])
        self.assertIn(0, pool_rows(self.conn))
        read = sim.guest_read(self.conn, 0)
        self.assertEqual(new_body, read["content"])
        self.assertTrue(pool_rows(self.conn)[0]["dirty"])
        # Still no slot, still no disk write.
        self.assertIsNone(self.slot(0)["owner"])
        self.assertEqual(0, self.disk(0)["write_count"])
        self.assertLessEqual(sim.get_pool_used(self.conn), cap)

    def test_rewrite_pool_page_strategy2_migrates_to_free_slot(self):
        # Tight cap: one seeded page (~79-96 bytes) fits, but the ~345-byte
        # compressed rewrite cannot stay in the pool.
        sim.set_pool_cap(self.conn, 200)
        sim.swap_out_pages(self.conn, [0])
        # Create an active target so slot 0 is protected; free outside slot 15.
        sim.create_batch(self.conn, 0, 1, 1)
        result = sim.guest_write(self.conn, 0, INCOMPRESSIBLE)
        self.assertEqual("pool_rewrite_to_free_slot", result["mode"])
        self.assertEqual(15, result["slot_no"])
        self.assertNotIn(0, pool_rows(self.conn))
        slot15 = self.slot(15)
        self.assertEqual(0, slot15["page_id"])
        self.assertEqual(1, slot15["dirty"])
        self.assertEqual(INCOMPRESSIBLE, slot15["content"])
        # Pool occupancy dropped back to zero.
        self.assertEqual(0, sim.get_pool_used(self.conn))

    def test_rewrite_pool_page_strategy3_swaps_with_resident_page(self):
        # Target 8..11 protects the slots freed by swap-out. Swap out two of
        # its resident pages (P8 in slot 9, P9 in slot 10).
        sim.create_batch(self.conn, 8, 0, 0)
        # Pool admits the two seeded pages (~96 each) but not the ~345-byte
        # rewrite; after P9 leaves there is still no room for a ~96-byte victim.
        sim.set_pool_cap(self.conn, 256)
        sim.swap_out_pages(self.conn, [8, 9])
        # The only free slots outside the area are 3 and 15; consume both via
        # misses so no outside free slot remains, only resident victims.
        sim.guest_read(self.conn, 14)
        sim.guest_read(self.conn, 15)
        self.assertEqual(
            [], [r["slot_no"] for r in sim.external_free_slots(self.conn, 8)]
        )
        # P0 (slot 0) is the lowest-numbered resident victim outside the area.
        result = sim.guest_write(self.conn, 9, INCOMPRESSIBLE)
        self.assertEqual("pool_rewrite_swap", result["mode"])
        self.assertEqual(0, result["slot_no"])
        self.assertEqual(0, result["swapped_page_id"])
        slot0 = self.slot(0)
        self.assertEqual(9, slot0["page_id"])
        self.assertEqual(INCOMPRESSIBLE, slot0["content"])
        # Victim P0 is now compressed in the pool; P9 left the pool.
        pool = pool_rows(self.conn)
        self.assertIn(0, pool)
        self.assertNotIn(9, pool)
        # The swapped-in body is charged by its compressed byte length:
        # pool now holds P8 (96) + victim P0 (79) = 175 bytes.
        self.assertEqual(
            pool[0]["compressed_len"] + pool[8]["compressed_len"],
            sim.get_pool_used(self.conn),
        )
        self.assertEqual(175, sim.get_pool_used(self.conn))

    def test_rewrite_pool_page_fails_when_no_placement_keeps_state(self):
        # Target 8..11 keeps its protected slots out of the outside free pool.
        sim.create_batch(self.conn, 8, 0, 0)
        # P0 compresses to 79 bytes. Admit it under cap 79, then tighten the
        # cap to 78 (below every resident victim, whose minimum is 79 bytes).
        sim.set_pool_cap(self.conn, 79)
        sim.swap_out_pages(self.conn, [0])
        sim.set_kv(self.conn, "pool_cap", "78")
        # Swap-out freed slot 0 (outside target 8..11); free slots are
        # {0, 3, 15}. Consume all outside free slots via misses so none remain.
        sim.guest_read(self.conn, 14)
        sim.guest_read(self.conn, 15)
        sim.guest_read(self.conn, 16)
        self.assertEqual(
            [], [r["slot_no"] for r in sim.external_free_slots(self.conn, 8)]
        )
        pool_before = dict(pool_rows(self.conn)[0])
        # The ~345-byte rewrite cannot stay (cap 78); no outside free slot for
        # migration; a swap would free 79 then need room for a victim of
        # >= 79 bytes under cap 78 — impossible. All three paths fail.
        with self.assertRaises(sim.PoolOverflow):
            sim.guest_write(self.conn, 0, INCOMPRESSIBLE)
        pool_after = pool_rows(self.conn)[0]
        # Body and occupancy unchanged after the failed rewrite.
        self.assertEqual(pool_before["compressed"], pool_after["compressed"])
        self.assertEqual(pool_before["compressed_len"], pool_after["compressed_len"])
        self.assertEqual(79, sim.get_pool_used(self.conn))

    # ------------------------------------------------------------- shrinking

    def test_lower_cap_prepares_paused_shrink_and_commits_atomically(self):
        sim.set_pool_cap(self.conn, sim.SLOT_COUNT * sim.PAGE_SIZE)
        sim.swap_out_pages(self.conn, [0, 2])
        used = sim.get_pool_used(self.conn)
        pages = pool_rows(self.conn)
        # Lower the cap below current usage; outside free slots include 0,2,15.
        target = used - pages[0]["compressed_len"]  # evicting one page suffices
        outcome = sim.set_pool_cap(self.conn, target)
        self.assertFalse(outcome["applied"])
        shrink = outcome["shrink"]
        self.assertEqual("paused", shrink["status"])
        # Old cap still in force while paused.
        self.assertEqual(sim.SLOT_COUNT * sim.PAGE_SIZE, sim.get_pool_cap(self.conn))
        self.assertTrue(shrink["staged_items"])

        committed = sim.resume_pool_shrink(self.conn, shrink["id"])
        result = committed["result"]
        self.assertTrue(result["applied"])
        self.assertEqual(target, sim.get_pool_cap(self.conn))
        self.assertLessEqual(sim.get_pool_used(self.conn), target)
        # New cap and the whole batch of slot placements took effect together.
        for item in result["migrated"]:
            slot = self.slot(item["target_slot"])
            self.assertEqual(sim.OLD_VM, slot["owner"])
            self.assertEqual(item["page_id"], slot["page_id"])
            self.assertNotIn(item["page_id"], pool_rows(self.conn))

    def test_shrink_replans_after_guest_rewrite_and_slot_takeover(self):
        sim.set_pool_cap(self.conn, sim.SLOT_COUNT * sim.PAGE_SIZE)
        sim.swap_out_pages(self.conn, [0, 2])
        used = sim.get_pool_used(self.conn)
        pages = pool_rows(self.conn)
        # Require exactly one page to be evicted (evicting the largest suffices).
        largest = max(p["compressed_len"] for p in pages.values())
        target = used - largest
        outcome = sim.set_pool_cap(self.conn, target)
        shrink = outcome["shrink"]
        staged_page = shrink["prepared_plan"]["planned_items"][0]["page_id"]
        staged_slot = shrink["prepared_plan"]["planned_items"][0]["target_slot"]

        # Guest rewrites the staged pool page; the compressible new body stays
        # in the pool, so the page the shrink moves still carries latest data.
        latest = f"LATEST-P{staged_page:02d} " + "RESHUFFLE " * 20
        sim.guest_write(self.conn, staged_page, latest)
        # Occupy the originally planned free slot via a miss when it is the
        # sole outside free slot 15; the shrink must then reselect.
        if staged_slot == 15:
            sim.create_batch(self.conn, 0, 0, 0)
            sim.guest_read(self.conn, 14)  # takes slot 15
            self.assertEqual(14, self.slot(15)["page_id"])

        committed = sim.resume_pool_shrink(self.conn, shrink["id"])
        # The committed batch never reuses a slot the guest took.
        for item in committed["result"]["migrated"]:
            self.assertNotEqual(15, item["target_slot"])
            slot = self.slot(item["target_slot"])
            self.assertEqual(sim.OLD_VM, slot["owner"])
            self.assertEqual(item["page_id"], slot["page_id"])
        # If the rewritten page was migrated, it carries the latest body.
        migrated_ids = {m["page_id"] for m in committed["result"]["migrated"]}
        if staged_page in migrated_ids:
            dest = next(
                m["target_slot"] for m in committed["result"]["migrated"]
                if m["page_id"] == staged_page
            )
            self.assertEqual(latest, self.slot(dest)["content"])
        self.assertLessEqual(sim.get_pool_used(self.conn), target)
        self.assertEqual(target, sim.get_pool_cap(self.conn))

    def test_shrink_fails_without_placement_and_leaves_no_partial_move(self):
        sim.set_pool_cap(self.conn, sim.SLOT_COUNT * sim.PAGE_SIZE)
        # Use target 8..11: swapping its resident pages out frees only slots
        # *inside* the protected area; the outside free slots are 3 and 15.
        sim.create_batch(self.conn, 8, 0, 0)
        sim.swap_out_pages(self.conn, [8, 9])
        # Consume every free slot outside the target via misses.
        sim.guest_read(self.conn, 14)
        sim.guest_read(self.conn, 15)
        self.assertEqual(
            [], [r["slot_no"] for r in sim.external_free_slots(self.conn, 8)]
        )
        cap_before = sim.get_pool_cap(self.conn)
        used_before = sim.get_pool_used(self.conn)
        # Lowering below current usage now has no eligible outside free slot.
        with self.assertRaises(sim.ConflictError):
            sim.set_pool_cap(self.conn, used_before - 1)
        # No shrink committed; cap and occupancy unchanged, pages still pooled.
        self.assertEqual(cap_before, sim.get_pool_cap(self.conn))
        self.assertEqual(used_before, sim.get_pool_used(self.conn))
        self.assertEqual({8, 9}, set(pool_rows(self.conn)))
        # Freed target slots remain free (protected), no partial migration.
        self.assertIsNone(self.slot(9)["owner"])
        self.assertIsNone(self.slot(10)["owner"])

    def test_reject_shrink_keeps_old_cap(self):
        sim.set_pool_cap(self.conn, sim.SLOT_COUNT * sim.PAGE_SIZE)
        sim.swap_out_pages(self.conn, [0])
        old_cap = sim.get_pool_cap(self.conn)
        used = sim.get_pool_used(self.conn)
        outcome = sim.set_pool_cap(self.conn, max(0, used - 10))
        self.assertFalse(outcome["applied"])
        shrink = outcome["shrink"]
        sim.reject_pool_shrink(self.conn, shrink["id"])
        self.assertEqual(old_cap, sim.get_pool_cap(self.conn))
        self.assertIn(0, pool_rows(self.conn))
        refreshed = sim.get_current_shrink(self.conn)
        self.assertEqual("rejected", refreshed["status"])

    def test_restart_voids_uncommitted_shrink_but_keeps_guest_writes(self):
        sim.set_pool_cap(self.conn, sim.SLOT_COUNT * sim.PAGE_SIZE)
        sim.swap_out_pages(self.conn, [0, 2])
        old_cap = sim.get_pool_cap(self.conn)
        outcome = sim.set_pool_cap(self.conn, 100)
        shrink_id = outcome["shrink"]["id"]
        # A guest write committed independently before the restart.
        sim.guest_write(self.conn, 1, "GUEST-WRITE-KEPT")
        # Simulate process restart: drop the in-process initialization marker,
        # reopen the file and reinitialize.
        self.conn.close()
        sim._INITIALIZED_DBS.discard(self.db_path)
        self.conn = sim.connect(self.db_path)
        sim.init_db(self.conn)

        shrink = dict(self.conn.execute(
            "SELECT * FROM pool_shrinks WHERE id=?", (shrink_id,)
        ).fetchone())
        self.assertEqual("void_restart", shrink["status"])
        self.assertEqual(old_cap, sim.get_pool_cap(self.conn))
        # No partial migration, staging cleared; pool pages intact.
        self.assertEqual({0, 2}, set(pool_rows(self.conn)))
        self.assertEqual(
            0,
            self.conn.execute(
                "SELECT COUNT(*) AS c FROM pool_shrink_items"
            ).fetchone()["c"],
        )
        # The independently committed guest write survives.
        self.assertIn("GUEST-WRITE-KEPT", self.slot(1)["content"])

    def test_higher_cap_applies_immediately_and_state_reports_pool(self):
        outcome = sim.set_pool_cap(self.conn, 8192)
        self.assertTrue(outcome["applied"])
        self.assertEqual(8192, sim.get_pool_cap(self.conn))
        state = sim.get_state(self.conn)
        self.assertEqual(8192, state["pool"]["cap"])
        self.assertEqual(0, state["pool"]["used"])
        self.assertEqual([], state["pool"]["page_ids"])

    def test_swap_in_body_charged_compressed_bytes_and_disk_never_written(self):
        sim.set_pool_cap(self.conn, sim.SLOT_COUNT * sim.PAGE_SIZE)
        sim.swap_out_pages(self.conn, [0, 1, 2])
        total = sum(p["compressed_len"] for p in pool_rows(self.conn).values())
        self.assertEqual(total, sim.get_pool_used(self.conn))
        for pid in (0, 1, 2):
            self.assertEqual(0, self.disk(pid)["write_count"])


if __name__ == "__main__":
    unittest.main()
