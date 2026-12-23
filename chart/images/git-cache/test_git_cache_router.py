import importlib.util
import pathlib
import unittest
from unittest import mock


MODULE_PATH = pathlib.Path(__file__).with_name("git-cache-router.py")
SPEC = importlib.util.spec_from_file_location("git_cache_router", MODULE_PATH)
router = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(router)


class RouterUnitTests(unittest.TestCase):
    def test_repository_key_ignores_mode_operation_and_query(self):
        expected = "github.com/example/repo.git"
        paths = [
            "/github.com/example/repo.git/info/refs?service=git-upload-pack",
            "/fresh/github.com/example/repo.git/info/refs?service=git-upload-pack",
            "/cache/github.com/example/repo.git/git-upload-pack",
        ]
        self.assertEqual([expected] * len(paths), [router.repository_key(path) for path in paths])

    def test_repository_key_rejects_non_git_paths(self):
        self.assertIsNone(router.repository_key("/healthz"))
        self.assertIsNone(router.repository_key("/github.com/example/repo/info/refs"))

    def test_rendezvous_order_is_stable_and_complete(self):
        shards = ("shard-0:8080", "shard-1:8080")
        first = router.ordered_shards("github.com/example/repo.git", shards)
        second = router.ordered_shards("github.com/example/repo.git", shards)
        self.assertEqual(first, second)
        self.assertEqual(set(shards), set(first))

    def test_split_shard_defaults_port(self):
        self.assertEqual(("shard-0", 8080), router.split_shard("shard-0"))
        self.assertEqual(("shard-0", 9000), router.split_shard("shard-0:9000"))

    def test_client_disconnect_does_not_fallback_to_other_shards(self):
        handler = mock.Mock()
        handler.path = "/github.com/example/repo.git/info/refs?service=git-upload-pack"
        handler.headers = {}
        handler.close_connection = False
        handler.proxy.side_effect = router.ClientDisconnected()

        with mock.patch.object(
            router, "SHARDS", ("shard-0:8080", "shard-1:8080")
        ), mock.patch.object(
            router, "ordered_shards", return_value=("shard-0:8080", "shard-1:8080")
        ):
            router.Handler.handle_request(handler)

        handler.proxy.assert_called_once_with("shard-0:8080", b"")
        handler.respond_text.assert_not_called()
        self.assertTrue(handler.close_connection)

    def test_broken_pipe_while_sending_headers_is_a_client_disconnect(self):
        handler = mock.Mock()
        handler.command = "GET"
        handler.path = "/github.com/example/repo.git/info/refs?service=git-upload-pack"
        handler.headers = {}
        handler.close_connection = False
        handler.end_headers.side_effect = BrokenPipeError("client disconnected")
        response = mock.Mock(status=200, reason="OK")
        response.getheaders.return_value = []
        connection = mock.Mock()
        connection.getresponse.return_value = response

        with mock.patch.object(
            router.http.client, "HTTPConnection", return_value=connection
        ):
            with self.assertRaises(router.ClientDisconnected):
                router.Handler.proxy(handler, "shard-0:8080", b"")

        self.assertTrue(handler.close_connection)
        connection.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
