from tgdl.naming import sanitize_filename


def test_sanitize_filename():
    assert sanitize_filename("../bad name?.mp4") == "bad-name-.mp4"

