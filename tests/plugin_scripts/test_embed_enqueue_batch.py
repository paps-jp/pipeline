"""image-hash-extract: image-embed への受け渡しをバッチの最後に 1 回にまとめる (embed_enqueue_batch)。

    python test_embed_enqueue_batch.py     # 何にもつながない (HTTP は偽物、 DB / GPU は使わない)

production_main.py と同じディレクトリに置いて走らせる。
"""
from __future__ import annotations

import io
import json
import os
from pathlib import Path

import production_main as m


# ── 偽の制御 API ───────────────────────────────────────────────────────────
class _Api:
    """urllib.request.urlopen の代わり。 来た要求を覚え、 指示どおりに失敗する。"""

    def __init__(self):
        self.posts = []          # (url, [pk, ...])
        self.fail = 0            # 先頭から何回失敗させるか
        self.inserted = None     # None = 送られた数をそのまま返す

    def __call__(self, req, timeout=None):
        body = json.loads(req.data.decode("utf-8"))
        pks = [int(i["pk"]) for i in body["items"]]
        assert all(i["extra"] == {} for i in body["items"])
        assert req.get_method() == "POST" and req.headers["Content-type"] == "application/json"
        self.posts.append((req.full_url, pks))
        if self.fail > 0:
            self.fail -= 1
            raise OSError("api boom")
        n = len(pks) if self.inserted is None else self.inserted
        return _Resp(json.dumps({"inserted": n}).encode())


class _Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _patched(fn):
    def run():
        saved = (m.urllib.request.urlopen, m.EMBED_ENQUEUE_RETRY_WAIT_S, m.EMBED_ENQUEUE_CHUNK, m.process)
        api = _Api()
        m.urllib.request.urlopen = api
        m.EMBED_ENQUEUE_RETRY_WAIT_S = 0.0
        try:
            fn(api)
        finally:
            (m.urllib.request.urlopen, m.EMBED_ENQUEUE_RETRY_WAIT_S, m.EMBED_ENQUEUE_CHUNK, m.process) = saved
    run.__name__ = fn.__name__
    return run


URL = "http://ctl.invalid:8001"
EMBED = URL + "/api/v1/workloads/image-embed/tasks/batch"


def _state(batch: bool, **kw):
    st = {"ctrl_url": URL, "embed_enqueue_batch": batch, "_embed_defer": None, "dry_write": False,
          "raw_minio": None, "det_batch": False, "det_batch_obj": None, "max_image_bytes": 1 << 20}
    st.update(kw)
    return st


class _Task:
    def __init__(self, pk):
        self.pk = str(pk)


def _fake_process(faces_by_image, raise_on=()):
    """本物の process() の受け渡しの部分だけを同じ形でなぞる (DB と検出は省く)。"""
    def process(task, ctx, state):
        image_id = int(task.pk)
        if image_id in raise_on:
            raise RuntimeError("process boom")
        out = {"image_id": image_id}
        inserted_face_ids = faces_by_image.get(image_id, [])
        commit_ok = True
        if commit_ok and inserted_face_ids and not state["dry_write"]:
            m._embed_handoff(state, out, inserted_face_ids)
        return out
    return process


# ── 既定 (まとめない) は今までどおり ────────────────────────────────────────
@_patched
def test_off_sends_one_request_per_image_with_faces_exactly_as_before(api):
    faces = {1: [101, 102], 2: [], 3: [103]}
    m.process = _fake_process(faces)
    st = _state(False)
    res = m.process_batch([_Task(1), _Task(2), _Task(3)], None, st)
    assert api.posts == [(EMBED, [101, 102]), (EMBED, [103])], api.posts
    assert res == [{"image_id": 1, "embed_enqueued": 2}, {"image_id": 2},
                   {"image_id": 3, "embed_enqueued": 1}], res
    assert st["_embed_defer"] is None


@_patched
def test_off_a_failed_request_is_swallowed_as_before(api):
    api.fail = 1
    out = {}
    m._embed_handoff(_state(False), out, [7, 8])
    assert out == {"embed_enqueued": 0} and len(api.posts) == 1      # 警告だけ出して 0 (やり直さない)


@_patched
def test_a_single_process_call_outside_a_batch_always_sends_on_the_spot(api):
    out = {}
    m._embed_handoff(_state(True), out, [5])      # 設定が ON でも、 バッチの外では預からない
    assert out == {"embed_enqueued": 1} and api.posts == [(EMBED, [5])]


# ── まとめる ───────────────────────────────────────────────────────────────
@_patched
def test_on_sends_the_whole_batch_in_one_request_in_order(api):
    faces = {1: [101, 102], 2: [], 3: [103], 4: [104, 105, 106]}
    m.process = _fake_process(faces)
    st = _state(True)
    res = m.process_batch([_Task(i) for i in (1, 2, 3, 4)], None, st)
    assert api.posts == [(EMBED, [101, 102, 103, 104, 105, 106])], api.posts
    assert [r.get("embed_enqueued") for r in res] == [2, None, 1, 3]
    assert [r.get("embed_deferred") for r in res] == [2, None, 1, 3]
    s = res[0]["embed_enqueue_batch"]
    assert (s["images"], s["faces"], s["inserted"], s["posts"]) == (3, 6, 6, 1) and s["ms"] >= 0, s
    assert "failed_faces" not in s
    assert all("embed_enqueue_batch" not in r for r in res[1:])
    assert st["_embed_defer"] is None             # バッチが終わったら閉じる
    json.dumps(res)                               # run の記録にそのまま書ける


@_patched
def test_on_sends_the_same_ids_as_off(api):
    faces = {i: list(range(i * 10, i * 10 + (i % 4))) for i in range(1, 51)}
    m.process = _fake_process(faces)
    m.process_batch([_Task(i) for i in range(1, 51)], None, _state(False))
    off = [pk for _, pks in api.posts for pk in pks]
    n_off = len(api.posts)
    api.posts.clear()
    m.process_batch([_Task(i) for i in range(1, 51)], None, _state(True))
    on = [pk for _, pks in api.posts for pk in pks]
    assert on == off and len(on) == sum(len(v) for v in faces.values())
    assert n_off == sum(1 for v in faces.values() if v) == 38 and len(api.posts) == 1


@_patched
def test_on_nothing_to_send_means_no_request(api):
    m.process = _fake_process({})
    res = m.process_batch([_Task(1), _Task(2)], None, _state(True))
    assert api.posts == [] and res == [{"image_id": 1}, {"image_id": 2}]


@_patched
def test_on_a_failed_request_is_retried_once(api):
    api.fail = 1
    m.process = _fake_process({1: [11], 2: [12]})
    res = m.process_batch([_Task(1), _Task(2)], None, _state(True))
    assert api.posts == [(EMBED, [11, 12]), (EMBED, [11, 12])]
    s = res[0]["embed_enqueue_batch"]
    assert s["posts"] == 2 and s["inserted"] == 2 and "failed_faces" not in s, s
    assert [r["embed_enqueued"] for r in res] == [1, 1]


@_patched
def test_on_two_failures_are_reported_and_the_batch_result_survives(api):
    api.fail = 2
    m.process = _fake_process({1: [11], 2: [12, 13]})
    res = m.process_batch([_Task(1), _Task(2)], None, _state(True))
    assert len(api.posts) == 2
    s = res[0]["embed_enqueue_batch"]
    assert s["failed_faces"] == 3 and s["inserted"] == 0 and s["posts"] == 2, s
    # 送れていないので embed_enqueued は付けない (預けた数は残る = 記録から分かる)
    assert all("embed_enqueued" not in r for r in res)
    assert [r["embed_deferred"] for r in res] == [1, 2]


@_patched
def test_on_faces_committed_before_a_later_image_blows_up_are_still_sent(api):
    m.process = _fake_process({1: [11], 3: [13]}, raise_on={2})
    st = _state(True)
    res = m.process_batch([_Task(1), _Task(2), _Task(3)], None, st)
    assert api.posts == [(EMBED, [11, 13])]
    assert res[1] == {"_error": "process raised: process boom"}
    assert st["_embed_defer"] is None


@_patched
def test_on_a_large_batch_is_split_and_a_failed_part_does_not_stop_the_rest(api):
    m.EMBED_ENQUEUE_CHUNK = 4
    m.process = _fake_process({1: list(range(100, 110))})        # 1 枚に顔 10 個
    api.fail = 2                                                  # 最初の塊が 2 回とも失敗
    res = m.process_batch([_Task(1)], None, _state(True))
    assert [pks for _, pks in api.posts] == [[100, 101, 102, 103]] * 2 + [[104, 105, 106, 107], [108, 109]]
    s = res[0]["embed_enqueue_batch"]
    assert s["failed_faces"] == 4 and s["inserted"] == 6 and s["posts"] == 4, s


@_patched
def test_on_the_server_side_dedup_count_is_reported_as_is(api):
    api.inserted = 1                                              # 2 個送ったが 1 個は既に列に在った
    m.process = _fake_process({1: [11, 12]})
    res = m.process_batch([_Task(1)], None, _state(True))
    s = res[0]["embed_enqueue_batch"]
    assert s["faces"] == 2 and s["inserted"] == 1 and res[0]["embed_enqueued"] == 2


@_patched
def test_on_without_a_control_url_nothing_is_sent_and_it_is_reported(api):
    m.process = _fake_process({1: [11]})
    res = m.process_batch([_Task(1)], None, _state(True, ctrl_url=None))
    assert api.posts == [] and res[0]["embed_enqueue_batch"]["failed_faces"] == 1


@_patched
def test_a_stale_holding_place_from_a_crashed_batch_is_not_reused(api):
    m.process = _fake_process({2: [22]})
    st = _state(True)
    st["_embed_defer"] = [({"image_id": 1}, [999])]               # 前のバッチの残骸 (本来は起きない)
    m.process_batch([_Task(2)], None, st)
    assert api.posts == [(EMBED, [22])]                           # 古いものを混ぜて送らない


# ── 設定と配線 ─────────────────────────────────────────────────────────────
def test_the_setting_is_off_by_default_and_env_overrides_it():
    src = Path(m.__file__).read_text(encoding="utf-8")
    assert 'os.environ.get("PIPELINE_HASH_EMBED_ENQUEUE_BATCH")' in src
    assert 'or kwargs.get("embed_enqueue_batch", 0) or 0)),' in src

    def read(env, kwargs):                 # setup() の式と同じ読み方
        return bool(int(env.get("PIPELINE_HASH_EMBED_ENQUEUE_BATCH")
                        or kwargs.get("embed_enqueue_batch", 0) or 0))
    assert read({}, {}) is False and read({}, {"embed_enqueue_batch": 1}) is True
    assert read({"PIPELINE_HASH_EMBED_ENQUEUE_BATCH": "1"}, {}) is True
    assert read({}, {"embed_enqueue_batch": "0"}) is False


def test_process_hands_off_through_the_helper_in_the_same_place():
    """本物の process() は DB と検出が要るので走らせない。 配線が在ることだけ確かめる。"""
    src = Path(m.__file__).read_text(encoding="utf-8")
    block = ('    if commit_ok and inserted_face_ids and not state["dry_write"]:\n'
             '        _embed_handoff(state, out, inserted_face_ids)\n'
             '        _mark("embed_enqueue")\n')
    assert src.count(block) == 1
    assert src.count("_enqueue_embed_batch(state.get(\"ctrl_url\"), ") == 1    # 従来の送り方は helper の中だけ
    assert src.count("            _embed_flush(state)\n") == 1    # process_batch の finally の中
    assert 'state["_embed_defer"] = [] if state.get("embed_enqueue_batch") else None' in src


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    for n, f in tests:
        f()
        print("ok  ", n)
    print(f"{len(tests)} tests passed")
