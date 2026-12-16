from cute_claude.request_fingerprint import RequestFingerprints


def test_reports_first_changed_section_and_breakpoint_without_prompt_text():
    tracker = RequestFingerprints()
    message = {"role": "user", "content": [{"type": "text", "text": "private body",
                                           "cache_control": {"type": "ephemeral"}}]}
    body = {"model": "test", "system": "private system", "messages": [message]}
    first = tracker.observe("thread", body)
    appended = tracker.observe("thread", {**body, "messages": [message, {"content": "tail"}]})
    changed = tracker.observe("thread", {**body, "system": "other"})
    assert first["firstDiffField"] is first["idleGapMs"] is None
    assert first["cacheBreakpoints"] == [["messages", 0, 0]]
    assert appended["firstDiffField"] == "messages"
    assert appended["firstDiffIndex"] == 1
    assert appended["firstDiffOffset"] > 0
    assert changed["firstDiffField"] == "system"
    assert changed["firstDiffIndex"] is None
    assert "private" not in str(first)


def test_does_not_compare_different_models_or_threads():
    tracker = RequestFingerprints()
    body = {"model": "one", "system": "base", "messages": []}
    tracker.observe("parent", body)
    assert tracker.observe("child", {**body, "tools": [{}]})["firstDiffField"] is None
    assert tracker.observe("parent", {**body, "model": "two"})["idleGapMs"] is None
    assert tracker.observe("parent", {**body, "tools": [{}]})["firstDiffField"] == "tools"
