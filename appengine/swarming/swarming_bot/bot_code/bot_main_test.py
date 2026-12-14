#!/usr/bin/env vpython3
# Copyright 2013 The LUCI Authors. All rights reserved.
# Use of this source code is governed under the Apache License, Version 2.0
# that can be found in the LICENSE file.

import copy
import datetime  # noqa: F401
import json
import logging
import os
import random
import sys
import tempfile
import textwrap
import threading
import time
import unittest
import uuid
import zipfile

import test_env_bot_code

test_env_bot_code.setup_test_env()

# Creates a server mock for functions in net.py.
import net_utils  # noqa: E402

from api import bot  # noqa: E402
from api import os_utilities  # noqa: E402
from api.platforms import gce  # noqa: E402
from bot_code import bot_main  # noqa: E402
from bot_code import clock  # noqa: E402
from bot_code import remote_client  # noqa: E402
from depot_tools import fix_encoding  # noqa: E402
from utils import file_path  # noqa: E402
from utils import logging_utils  # noqa: E402
from utils import net  # noqa: E402
from utils import subprocess42  # noqa: E402
from utils import tools  # noqa: E402
from utils import zip_package  # noqa: E402


REQUEST_UUID = "7905e667-d415-48f1-9df7-f914541d6331"
FAKE_BOT_ID = "fake-bot-id"


class FakeThreadingEvent(object):
  def __init__(self):
    self.signaled = False
    self.slept = []
    self.now = 1234.0

  def is_set(self):
    return self.signaled

  def wait(self, timeout):
    self.slept.append(timeout)
    # Add extra time to emulate "real" sleeps and avoid floating point epsilon
    # issues when comparing how long we slept.
    self.now += max(0.0, timeout) + 0.0001
    return self.signaled

  def set(self):
    self.signaled = True

  def reset(self):
    self.signaled = False
    del self.slept[:]


class UnexpectedByDefault:
  """Mocks the function to make the test fail when it is called.

  This is a precaution against tests accidentally rebooting the host by calling
  unmocked _host_reboot or anything like that.
  """

  def __init__(self, test, module, func, collector=None):
    self.test = test
    self.func = func
    self.collector = collector
    self.unmocked = getattr(module, func)
    self.calls = None
    self.mock = None
    test.mock(module, func, self._mocked)

  def expect(self, mock=None):
    self.mock = mock
    self.calls = []
    return self.calls

  def _mocked(self, *args, **kwargs):
    if self.calls is None:
      self.test.fail("Unexpected %s call" % self.func)
    else:
      self.calls.append(self.collector(*args, **kwargs))
      if self.mock:
        return self.mock(*args, **kwargs)


class TestBotBase(net_utils.TestCase):
  maxDiff = None

  def setUp(self):
    super(TestBotBase, self).setUp()
    tools.clear_cache_all()
    # Throw away all swarming environ if running the test on Swarming. It may
    # interfere with the test.
    for k in os.environ:
      if k.startswith("SWARMING_"):
        os.environ.pop(k)
    self.root_dir = tempfile.mkdtemp(prefix="bot_main")
    self.old_cwd = os.getcwd()
    os.chdir(self.root_dir)
    self.url = "https://localhost:1"
    self.attributes = {
      "dimensions": {
        "foo": ["bar"],
        "id": [FAKE_BOT_ID],
        "pool": ["default"],
      },
      "state": {
        "cost_usd_hour": 3600.0,
        "rbe_instance": None,
        "sleep_streak": 0,
      },
      "version": "123",
    }
    self.mock(zip_package, "generate_version", lambda: "123")
    self.mock(bot, "_gen_session_id", lambda: "fake-session-id")
    self.mock(uuid, "uuid4", lambda: uuid.UUID(REQUEST_UUID))
    self.mock(os_utilities, "get_bot_id", lambda: FAKE_BOT_ID)
    self.mock(
      os_utilities, "get_dimensions", lambda: self.attributes["dimensions"]
    )
    self.mock(os_utilities, "get_state", lambda *_: self.attributes["state"])
    self.mock(
      bot_main,
      "get_config",
      lambda: {
        "server": self.url,
        "server_version": "must-be-ignored",
      },
    )

    self.mocked_download_bot = UnexpectedByDefault(
      test=self,
      module=bot_main,
      func="_download_bot",
      collector=lambda _botobj, version: version,
    )
    self.mocked_bot_restart = UnexpectedByDefault(
      test=self,
      module=bot_main,
      func="_bot_restart",
      collector=lambda _botobj, filepath=None: filepath,
    )
    self.mocked_host_reboot = UnexpectedByDefault(
      test=self,
      module=bot_main,
      func="_host_reboot",
      collector=lambda _botobj, message=None: message,
    )
    self.mocked_run_manifest = UnexpectedByDefault(
      test=self,
      module=bot_main,
      func="_run_manifest",
      collector=lambda _botobj, manifest, _rbe_session: manifest,
    )
    self.mocked_clean_cache = UnexpectedByDefault(
      test=self,
      module=bot_main,
      func="_clean_cache",
      collector=lambda _botobj: None,
    )

    self.orig_update_lkgbc = bot_main._update_lkgbc
    self.mock(bot_main, "_update_lkgbc", lambda _bot: False)
    self.mock(bot_main, "_TRAP_ALL_EXCEPTIONS", False)
    self.quit_bit = None  # see make_bot
    self.bot = None  # see make_bot
    self.clock = None  # see make_bot
    self.loop_state = None  # see make_bot
    self.expected_rbe_worker_props = None
    self.make_bot()

  def tearDown(self):
    os.chdir(self.old_cwd)
    file_path.rmtree(self.root_dir)
    super(TestBotBase, self).tearDown()

  def make_bot(self, auth_headers_cb=None):
    self.quit_bit = FakeThreadingEvent()
    self.bot = bot.Bot(
      remote_client.RemoteClientNative(
        self.url, auth_headers_cb, FAKE_BOT_ID, self.root_dir
      ),
      self.attributes,
      self.url,
      self.root_dir,
    )
    with self.bot.mutate_internals() as mut:
      mut.update_session_token("fake-session-token")
    bot_main._update_bot_attributes(self.bot, 0)
    self.clock = clock.Clock(self.quit_bit)
    self.clock._now_impl = lambda: self.quit_bit.now
    self.loop_state = bot_main._BotLoopState(
      self.bot, None, None, self.quit_bit, self.clock
    )

  def mock_rbe_worker_properties(self):
    with self.bot.mutate_internals() as mut:
      props = remote_client.WorkerProperties("rbe-pool-id", "rbe-pool-version")
      mut.update_rbe_worker_properties(props)
      self.attributes["state"]["rbe_worker_props"] = props.to_dict()
    self.expected_rbe_worker_props = props.to_dict()

  def poll_once(self):
    self.quit_bit.reset()
    self.loop_state.run(test_hook=lambda: False)

  def prep_hybrid_mode(self, rbe_params, scheduler="swarming"):
    self.loop_state.rbe_enable(rbe_params)
    self.loop_state._next_scheduler = scheduler
    self.loop_state._swarming_poll_timer.reset(0.0)

  def expected_poll_request(
    self,
    response,
    rbe_idle=None,
    sleep_streak=None,
    force=False,
    extra_headers=None,
  ):
    data = self.attributes

    def on_request(kwargs):
      self.assertEqual(kwargs["data"]["session"], "fake-session-token")
      self.assertEqual(kwargs["data"]["request_uuid"], REQUEST_UUID)
      self.assertEqual(kwargs["data"]["dimensions"], data["dimensions"])
      if rbe_idle is not None:
        self.assertEqual(kwargs["data"]["state"]["rbe_idle"], rbe_idle)
      if sleep_streak is not None:
        self.assertEqual(kwargs["data"]["state"]["sleep_streak"], sleep_streak)
      self.assertEqual(kwargs["data"].get("force", False), force)
      if extra_headers is not None:
        with_extra = dict(kwargs["headers"])
        with_extra.update(extra_headers)
        self.assertEqual(kwargs["headers"], with_extra)

    return "https://localhost:1/swarming/api/v1/bot/poll", on_request, response

  def expected_claim_request(
    self, claim_id, task_id, task_to_run_shard, task_to_run_id, response
  ):
    data = self.attributes

    def on_request(kwargs):
      self.assertEqual(kwargs["data"]["dimensions"], data["dimensions"])
      self.assertEqual(kwargs["data"]["state"], data["state"])
      self.assertEqual(kwargs["data"]["claim_id"], claim_id)
      self.assertEqual(kwargs["data"]["task_id"], task_id)
      self.assertEqual(kwargs["data"]["task_to_run_shard"], task_to_run_shard)
      self.assertEqual(kwargs["data"]["task_to_run_id"], task_to_run_id)

    return "https://localhost:1/swarming/api/v1/bot/claim", on_request, response

  def expected_task_update_request(self, task_id):
    def on_request(kwargs):
      self.assertEqual(kwargs["data"]["task_id"], task_id)

    return (
      "https://localhost:1/swarming/api/v1/bot/task_update/" + task_id,
      on_request,
      {},
    )

  def expect_bot_event_request(self, event, message):

    def on_request(kwargs):
      self.assertEqual(kwargs["data"]["event"], event)
      self.assertEqual(kwargs["data"]["message"], message)

    return (
      "https://localhost:1/swarming/api/v1/bot/event",
      on_request,
      {"ok": True},
    )

  def expected_rbe_create_request(self, fail=False):
    data = {"session": "fake-session-token"}
    if self.expected_rbe_worker_props:
      data["worker_properties"] = self.expected_rbe_worker_props

    def on_request(kwargs):
      self.assertEqual(kwargs["data"], data)

    return (
      "https://localhost:1/swarming/api/v1/bot/rbe/session/create",
      on_request,
      None
      if fail
      else {
        "session_id": "fake-rbe-session-id",
      },
    )

  def expected_rbe_update_request(
    self,
    status_in="OK",
    status_out="OK",
    lease_in=None,
    lease_out=None,
    blocking=False,
  ):
    data = {
      "status": status_in,
      "session": "fake-session-token",
    }
    if self.expected_rbe_worker_props:
      data["worker_properties"] = self.expected_rbe_worker_props
    if lease_in:
      data["lease"] = lease_in
    if not blocking:
      data["nonblocking"] = True

    def on_request(kwargs):
      self.assertEqual(kwargs["data"], data)
      # Emulate RBE blocking waiting for a lease.
      self.clock.sleep(10.0)

    response = {"status": status_out}
    if lease_out:
      response["lease"] = lease_out

    return (
      "https://localhost:1/swarming/api/v1/bot/rbe/session/update",
      on_request,
      response,
    )


class TestBotMain(TestBotBase):
  def setUp(self):
    super(TestBotMain, self).setUp()
    # __main__ does it for us.
    os.mkdir("logs")
    self.mock(self.bot, "post_error", self.fail)
    self.mock(os_utilities, "host_reboot", self.fail)
    self.mock(subprocess42, "call", self.fail)
    self.mock(time, "time", lambda: 100.0)
    self.mock(remote_client, "make_appengine_id", lambda *a: 42)
    self.mock(random, "uniform", lambda a, _b: a)
    self.mock(
      bot_main,
      "THIS_FILE",
      os.path.join(test_env_bot_code.BOT_DIR, "swarming_bot.zip"),
    )
    # Need to disable this otherwise it'd kill the current checkout.
    self.mock(bot_main, "_cleanup_bot_directory", lambda _: None)
    # Test results shouldn't depend on where they run. And they should not use
    # real GCE tokens.
    self.mock(gce, "is_gce", lambda: False)
    self.mock(
      gce,
      "oauth2_access_token_with_expiration",
      lambda *_args, **_kwargs: ("fake-access-token", 0),
    )
    # Ensures the global state is reset after each test case.
    self.mock(bot_main, "_BOT_CONFIG", None)
    self.mock(bot_main, "_EXTRA_BOT_CONFIG", None)
    self.mock(bot_main, "_QUARANTINED", None)
    self.mock(bot_main, "SINGLETON", None)

  def print_err_and_fail(self, _bot, msg, _task_id):
    print(msg)
    self.fail("post_error_task was called")

  def test_get_dimensions(self):
    from config import bot_config

    def get_dimensions(botobj):
      self.assertEqual(self.bot, botobj)
      return {"id": [FAKE_BOT_ID], "yo": ["dawh"]}

    self.mock(bot_config, "get_dimensions", get_dimensions)
    expected = {"id": [FAKE_BOT_ID], "yo": ["dawh"]}
    self.assertEqual(expected, bot_main._get_dimensions(self.bot)[0])

  def test_get_dimensions_extra(self):
    from config import bot_config

    def get_dimensions(botobj):
      self.assertEqual(self.bot, botobj)
      return {"id": [FAKE_BOT_ID], "yo": ["dawh"]}

    self.mock(bot_config, "get_dimensions", get_dimensions)

    # The extra version takes priority.
    class extra(object):
      def get_dimensions(self2, botobj):
        self.assertEqual(self.bot, botobj)
        return {"id": [FAKE_BOT_ID], "alternative": ["truth"]}

    self.mock(bot_main, "_EXTRA_BOT_CONFIG", extra())
    expected = {"id": [FAKE_BOT_ID], "alternative": ["truth"]}
    self.assertEqual(expected, bot_main._get_dimensions(self.bot)[0])

  def test_get_state(self):
    from config import bot_config

    def get_state(botobj):
      self.assertEqual(self.bot, botobj)
      return {"yo": "dawh"}

    self.mock(bot_config, "get_state", get_state)
    expected = {"sleep_streak": 0.1, "yo": "dawh"}
    self.assertEqual(expected, bot_main._get_state(self.bot, 0.1, None))

  def test_get_state_quarantine(self):
    botobj = bot_main.get_bot(bot_main.get_config())
    root = "c:\\" if sys.platform == "win32" else "/"

    def get_state(_):
      return {
        "disks": {
          root: {
            "free_mb": 0.1,
            "size_mb": 1000,
          },
          botobj.base_dir: {
            "free_mb": 0.1,
            "size_mb": 1000,
          },
        },
      }

    # This uses the default get_settings() values. The threshold used is
    # dependent on these values. This affects the error message below.
    # 'size' == 4096Mb
    # 'max_percent' == 15% * 1000Mb = 150Mb
    # 'min_percent' == 5% of 1000Mb == 50Mb
    # 'max_percent' is chosen.
    from config import bot_config

    self.mock(bot_config, "get_state", get_state)
    expected = {
      "disks": {
        "c:\\" if sys.platform == "win32" else "/": {
          "free_mb": 0.1,
          "size_mb": 1000,
        },
        botobj.base_dir: {
          "free_mb": 0.1,
          "size_mb": 1000,
        },
      },
      "quarantined": (
        "Not enough free disk space on %s. 0.1mib < 100.0mib\n"
        "Not enough free disk space on %s. 0.1mib < 150.0mib"
      )
      % (root, botobj.base_dir),
      "sleep_streak": 1,
    }
    self.assertEqual(expected, bot_main._get_state(botobj, 1, None))

  def test_get_dimensions_hook_bad_result(self):
    from config import bot_config

    def get_dimensions(botobj):
      self.assertEqual(self.bot, botobj)
      return {"invalid": "not-a-list"}

    self.mock(bot_config, "get_dimensions", get_dimensions)

    def get_state(botobj):
      self.assertEqual(self.bot, botobj)
      return {"yo": "dawh"}

    self.mock(bot_config, "get_state", get_state)

    expected = {
      "dimensions": {"foo": ["bar"], "id": [FAKE_BOT_ID], "pool": ["default"]},
      "state": {
        "quarantined": "get_dimensions() error: bad value for key 'invalid' "
        "(not a list or a tuple): 'not-a-list'",
        "sleep_streak": 0,
        "yo": "dawh",
      },
      "version": "123",
    }
    self.assertEqual(expected, bot_main.get_attributes(self.bot))

  def test_get_dimensions_changing_bot_id(self):
    from config import bot_config

    def get_dimensions(_botobj):
      return {"id": ["another"]}

    self.mock(bot_config, "get_dimensions", get_dimensions)

    def get_state(_botobj):
      return {"yo": "dawh"}

    self.mock(bot_config, "get_state", get_state)

    expected = {
      "dimensions": {"foo": ["bar"], "id": [FAKE_BOT_ID], "pool": ["default"]},
      "state": {
        "quarantined": 'get_dimensions() error: "id" dimension cannot be '
        "changed dynamically from ['fake-bot-id'] to "
        "['another']",
        "sleep_streak": 0,
        "yo": "dawh",
      },
      "version": "123",
    }
    self.assertEqual(expected, bot_main.get_attributes(self.bot))

  def test_hooks_raising_exceptions(self):
    from config import bot_config

    def get_dimensions(botobj):
      raise ValueError("Boom 1")

    self.mock(bot_config, "get_dimensions", get_dimensions)

    def get_state(botobj):
      raise ValueError("Boom 2")

    self.mock(bot_config, "get_state", get_state)

    attrs = bot_main.get_attributes(self.bot)
    expected = {"foo": ["bar"], "id": [FAKE_BOT_ID], "pool": ["default"]}
    self.assertEqual(expected, attrs["dimensions"])
    self.assertTrue(
      attrs["state"]["quarantined"].startswith("get_state() exception: Boom 2")
    )

  def test_get_disks_quarantine_empty(self):
    root = "c:\\" if sys.platform == "win32" else "/"
    disks = {
      self.bot.base_dir: {
        "free_mb": 0,
        "size_mb": 0,
      },
      root: {
        "free_mb": 0,
        "size_mb": 0,
      },
    }
    expected = (
      "Not enough free disk space on %s. 0.0mib < 1024.0mib\n"
      "Not enough free disk space on %s. 0.0mib < 4096.0mib"
    ) % (root, self.bot.base_dir)
    self.assertEqual(expected, bot_main._get_disks_quarantine(self.bot, disks))

  def test_get_disks_quarantine(self):
    root = "c:\\" if sys.platform == "win32" else "/"
    disks = {
      self.bot.base_dir: {
        "free_mb": 4096,
        "size_mb": 4096,
      },
      root: {
        "free_mb": 4096,
        "size_mb": 4096,
      },
    }
    expected = None
    self.assertEqual(expected, bot_main._get_disks_quarantine(self.bot, disks))

  def test_default_settings(self):
    # If this trigger, you either forgot to update bot_main.py or bot_config.py.
    from config import bot_config

    self.assertEqual(bot_main.DEFAULT_SETTINGS, bot_config.get_settings(None))

  def test_min_free_disk(self):
    # size_mb, size, min_percent, max_percent, expected
    data = [
      (0, 0, 0, 0, 0),
      # 1GB*10% = 100Mb
      (1000, 1000, 10.0, 20.0, 104857600),
      # size is between min_percent (104857600) and max_percent (209715200)
      (1000, 150000000, 10.0, 20.0, 150000000),
      # 1GB*20% = 200Mb
      (1000, 300000000, 10.0, 20.0, 209715200),
      # No max_percent, so use size
      (1000, 300000000, 10.0, 0, 300000000),
    ]
    for size_mb, size, minp, maxp, expected in data:
      infos = {"size_mb": size_mb}
      settings = {"size": size, "min_percent": minp, "max_percent": maxp}
      actual = bot_main._min_free_disk(infos, settings)
      self.assertEqual(expected, actual)

  def test_run_isolated_flags_min_free_inodes(self):
    self.mock(os_utilities, "get_disk_size", lambda _: 1000)
    self.mock(file_path, "get_total_inodes", lambda _: 1000000)
    # 7% of the total inodes by default.
    flags = bot_main._run_isolated_flags(self.bot)
    i = flags.index("--min-free-inodes")
    self.assertEqual("70000", flags[i + 1])

  def test_run_isolated_flags_min_free_inodes_disabled(self):
    self.mock(os_utilities, "get_disk_size", lambda _: 1000)
    self.mock(file_path, "get_total_inodes", lambda _: 1000000)
    settings = copy.deepcopy(bot_main.DEFAULT_SETTINGS)
    settings["free_partition"]["bot"]["min_free_inodes_percent"] = 0.0
    self.mock(bot_main, "_get_settings", lambda _: settings)
    flags = bot_main._run_isolated_flags(self.bot)
    self.assertNotIn("--min-free-inodes", flags)

  def test_run_isolated_flags_min_free_inodes_no_inode_limit(self):
    self.mock(os_utilities, "get_disk_size", lambda _: 1000)
    # The file system doesn't report inodes.
    self.mock(file_path, "get_total_inodes", lambda _: None)
    flags = bot_main._run_isolated_flags(self.bot)
    self.assertNotIn("--min-free-inodes", flags)

  def test_dict_deep_merge(self):
    a = {
      "a": {
        "a": 1,
        "b": 2,
      },
    }
    b = {
      "a": {
        "b": 3,
        "c": 4,
      },
    }
    expected = {
      "a": {
        "a": 1,
        "b": 3,
        "c": 4,
      },
    }
    self.assertEqual(expected, bot_main._dict_deep_merge(a, b))
    self.assertEqual(a, bot_main._dict_deep_merge(a, None))
    self.assertEqual(a, bot_main._dict_deep_merge(None, a))

  def test_setup_bot(self):
    from config import bot_config

    self.mock(bot_config, "setup_bot", lambda _bot: False)
    restarts = self.mocked_host_reboot.expect()
    bot_main.setup_bot(None, False)
    self.assertEqual(
      ["Starting new swarming bot: %s" % bot_main.THIS_FILE], restarts
    )

  def test_post_error_task(self):
    self.mock(time, "time", lambda: 126.0)
    self.mock(logging, "error", lambda *_, **_kw: None)
    self.assertEqual(FAKE_BOT_ID, self.bot.id)
    self.expected_requests(
      [
        (
          "https://localhost:1/swarming/api/v1/bot/task_error/23",
          {
            "data": {
              "id": self.bot.id,
              "message": "error",
              "client_error": {
                "missing_cas": [],
                "missing_cipd": [],
              },
              "task_id": 23,
              "session": "fake-session-token",
            },
            "expected_error_codes": None,
            "follow_redirects": False,
            "headers": {
              "Cookie": "GOOGAPPUID=42",
              "X-Luci-Swarming-Bot-ID": FAKE_BOT_ID,
            },
            "timeout": remote_client.NET_CONNECTION_TIMEOUT_SEC,
            "max_attempts": remote_client.NET_MAX_ATTEMPTS,
          },
          {"resp": 1},
        ),
      ]
    )
    self.assertEqual(True, bot_main._post_error_task(self.bot, "error", 23))

  def test_do_handshake(self):
    # Ensures the injected code was called. Ensures the injected name is
    # 'injected', that it can imports the base one.

    # Hack into bot_config.
    bot_config = bot_main._get_bot_config()
    bot_config.base_func = lambda: "yo"
    try:

      def do_handshake(attributes, _session_id):
        return {
          "session": "fake-session-token",
          "bot_version": attributes["version"],
          "bot_group_cfg": None,
          "bot_config": textwrap.dedent("""
              from config import bot_config
              def get_dimensions(_):
                return {
                  'alternative': __name__,
                  'bot_config': bot_config.__file__,
                  'called': bot_config.base_func(),
                }
              """),
        }

      self.mock(self.bot.remote, "do_handshake", do_handshake)
      bot_main._do_handshake(self.bot, self.quit_bit)
      expected = {
        "alternative": "injected",
        "bot_config": bot_config.__file__,
        "called": "yo",
      }
      self.assertEqual(
        expected, bot_main._EXTRA_BOT_CONFIG.get_dimensions(self.bot)
      )
    finally:
      del bot_config.base_func

  def test_call_hook_both(self):
    # Both hooks must be called.
    first = threading.Event()
    second = threading.Event()
    from config import bot_config

    def on_bot_shutdown_1(botobj):
      self.assertEqual(self.bot, botobj)
      first.set()

    self.mock(bot_config, "on_bot_shutdown", on_bot_shutdown_1)

    class extra(object):
      def on_bot_shutdown(self2, botobj):
        self.assertEqual(self.bot, botobj)
        second.set()

    self.mock(bot_main, "_EXTRA_BOT_CONFIG", extra())
    bot_main._call_hook(True, self.bot, "on_bot_shutdown")
    self.assertTrue(first.is_set())
    self.assertTrue(second.is_set())

  def test_run_bot(self):
    self.mocked_clean_cache.expect()

    # Test the run_bot() loop. Does not use self.bot.
    fake_event = FakeThreadingEvent()
    fake_clock = clock.Clock(fake_event)
    fake_clock._now_impl = lambda: fake_event.now
    self.mock(threading, "Event", lambda: fake_event)
    self.mock(clock, "Clock", lambda _: fake_clock)
    self.mock(time, "time", lambda: fake_event.now)

    orig = bot_main.get_bot
    botobj = [None]

    def get_bot(config):
      botobj[0] = orig(config)
      return botobj[0]

    self.mock(bot_main, "get_bot", get_bot)

    # Polling will happen with an extra dimensions returned in the handshake.
    def payload(sleep_streak, extra):
      attrs = copy.deepcopy(self.attributes)
      attrs["dimensions"]["bot_side"] = ["A"]
      attrs["state"] = {
        "bot_config": {"name": None, "revision": None},
        "cost_usd_hour": 3600.0,
        "rbe_instance": None,
        "sleep_streak": sleep_streak,
      }
      attrs["session"] = "fake-session-token"
      attrs.update(extra)
      return attrs

    def expect_poll(sleep_streak, resp):
      return (
        "https://localhost:1/swarming/api/v1/bot/poll",
        {
          "data": payload(sleep_streak, {"request_uuid": REQUEST_UUID}),
          "expected_error_codes": None,
          "follow_redirects": False,
          "headers": {
            "Cookie": "GOOGAPPUID=42",
            "X-Luci-Swarming-Bot-ID": FAKE_BOT_ID,
          },
          "timeout": remote_client.NET_CONNECTION_TIMEOUT_SEC,
          "max_attempts": 1,
        },
        resp,
      )

    handshake_attrs = self.attributes.copy()
    handshake_attrs["session_id"] = "fake-session-id"

    self.expected_requests(
      [
        (
          "https://localhost:1/swarming/api/v1/bot/server_ping",
          {},
          "foo",
          None,
        ),
        (
          "https://localhost:1/swarming/api/v1/bot/handshake",
          {
            "data": handshake_attrs,
            "expected_error_codes": None,
            "follow_redirects": False,
            "headers": {
              "Cookie": "GOOGAPPUID=42",
              "X-Luci-Swarming-Bot-ID": FAKE_BOT_ID,
            },
            "timeout": remote_client.NET_CONNECTION_TIMEOUT_SEC,
            "max_attempts": remote_client.NET_MAX_ATTEMPTS,
          },
          None,  # fails, gets retried
        ),
        (
          "https://localhost:1/swarming/api/v1/bot/handshake",
          {
            "data": handshake_attrs,
            "expected_error_codes": None,
            "follow_redirects": False,
            "headers": {
              "Cookie": "GOOGAPPUID=42",
              "X-Luci-Swarming-Bot-ID": FAKE_BOT_ID,
            },
            "timeout": remote_client.NET_CONNECTION_TIMEOUT_SEC,
            "max_attempts": remote_client.NET_MAX_ATTEMPTS,
          },
          {
            "bot_version": "123",
            "session": "fake-session-token",
            "server": self.url,
            "server_version": 1,
            "bot_group_cfg": {
              "dimensions": {"bot_side": ["A"]},
            },
          },
        ),
        expect_poll(0, {"cmd": "sleep", "duration": 1.0}),
        expect_poll(1, {"cmd": "sleep", "duration": 1.0}),
        expect_poll(2, None),  # fails, gets retried
        expect_poll(2, None),  # fails, gets retried
        expect_poll(2, {"cmd": "sleep", "duration": 1.0}),
        expect_poll(3, {"cmd": "terminate", "task_id": "terminate-id"}),
        # Reports the termination task as finished.
        (
          "https://localhost:1/swarming/api/v1/bot/task_update/terminate-id",
          {
            "data": {
              "id": FAKE_BOT_ID,
              "task_id": "terminate-id",
              "duration": 0,
              "exit_code": 0,
              "session": "fake-session-token",
            },
            "expected_error_codes": None,
            "follow_redirects": False,
            "headers": {
              "Cookie": "GOOGAPPUID=42",
              "X-Luci-Swarming-Bot-ID": FAKE_BOT_ID,
            },
            "timeout": remote_client.NET_CONNECTION_TIMEOUT_SEC,
            "max_attempts": remote_client.NET_MAX_ATTEMPTS,
          },
          {
            "ok": True,
          },
        ),
        # Reports that the bot is shutting down.
        (
          "https://localhost:1/swarming/api/v1/bot/event",
          {
            "data": payload(
              3,
              {
                "event": "bot_shutdown",
                "message": "Signal was received",
              },
            ),
            "expected_error_codes": None,
            "follow_redirects": False,
            "headers": {
              "Cookie": "GOOGAPPUID=42",
              "X-Luci-Swarming-Bot-ID": FAKE_BOT_ID,
            },
            "timeout": remote_client.NET_CONNECTION_TIMEOUT_SEC,
            "max_attempts": remote_client.NET_MAX_ATTEMPTS,
          },
          {
            "ok": True,
          },
        ),
      ]
    )

    bot_main._run_bot(None)

    self.assertEqual(
      self.attributes["dimensions"]["id"][0], os.environ["SWARMING_BOT_ID"]
    )

    self.assertEqual(
      {
        "bot_side": ["A"],
        "foo": ["bar"],
        "id": [FAKE_BOT_ID],
        "pool": ["default"],
      },
      botobj[0].dimensions,
    )

  def test_poll_server_unexpected_exception(self):
    # Enable it back, we want to test it now.
    self.mock(bot_main, "_TRAP_ALL_EXCEPTIONS", True)

    def mocked_restart(*_args, **_kwargs):
      raise Exception("Totally random exception")

    self.mocked_bot_restart.expect(mocked_restart)

    errs = []
    self.mock(self.bot, "post_error", errs.append)

    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "bot_restart",
            "message": "Restart now",
          }
        ),
      ]
    )
    self.poll_once()

    # Reported the error.
    self.assertEqual(1, len(errs))
    self.assertTrue(
      errs[0].startswith(
        "Exception in maybe_terminate: Totally random exception\n"
      ),
      errs[0],
    )
    del errs[:]

    # Do it again. The error should be dedupped.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "bot_restart",
            "message": "Restart now",
          }
        ),
      ]
    )
    self.poll_once()
    self.assertEqual(0, len(errs))

    # >10 min later, the error is reported again.
    self.quit_bit.reset()
    self.clock.sleep(601)
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "bot_restart",
            "message": "Restart now",
          }
        ),
      ]
    )
    self.poll_once()
    self.assertEqual(1, len(errs))

  def test_poll_server_sleep(self):
    from config import bot_config

    called = []
    self.mock(bot_config, "on_bot_idle", lambda _bot, _s: called.append(1))

    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "sleep",
            "duration": 123,
          }
        ),
      ]
    )

    self.poll_once()
    self.assertEqual([123], self.quit_bit.slept)
    self.assertEqual([1], called)

  def test_poll_server_sleep_with_auth(self):
    self.make_bot(lambda: ({"A": "a"}, time.time() + 3600))

    # Expect the additional header.
    req = {
      "cmd": "sleep",
      "duration": 123,
    }
    self.expected_requests(
      [
        self.expected_poll_request(req, extra_headers={"A": "a"}),
      ]
    )
    self.poll_once()
    self.assertEqual([123], self.quit_bit.slept)

  def test_poll_server_run(self):
    manifest = self.mocked_run_manifest.expect()
    clean = self.mocked_clean_cache.expect()

    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "run",
            "manifest": {"foo": "bar"},
          }
        ),
      ]
    )
    self.poll_once()

    self.assertEqual([{"foo": "bar"}], manifest)
    self.assertEqual([None], clean)

  def test_poll_server_run_one_shot(self):
    self.loop_state = bot_main._BotLoopState(
      self.bot,
      None,
      None,
      self.quit_bit,
      self.clock,
      one_shot=True,
    )
    self.mocked_run_manifest.expect()
    self.mocked_clean_cache.expect()
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "run",
            "manifest": {"task_id": "task-id"},
          }
        ),
      ]
    )

    self.poll_once()

    self.assertTrue(self.bot.pending_bot_shutdown)
    self.assertEqual([], self.quit_bit.slept)

  def test_poll_server_update(self):
    self.mocked_download_bot.expect(
      lambda _bot, version: "downloaded_%s.zip" % version,
    )
    restarts = self.mocked_bot_restart.expect()
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "update",
            "version": "123",
          }
        ),
      ]
    )
    self.poll_once()
    self.assertEqual(['downloaded_123.zip'], restarts)

  def test_one_shot_does_not_count_rbe_noop_lease(self):
    self.loop_state = bot_main._BotLoopState(
      self.bot,
      None,
      None,
      self.quit_bit,
      self.clock,
      one_shot=True,
    )
    self.mocked_clean_cache.expect()
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          }
        ),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(
          lease_out={
            "id": "noop-lease",
            "payload": {"noop": True},
            "state": "PENDING",
          }
        ),
      ]
    )

    self.poll_once()

    self.assertFalse(self.bot.pending_bot_shutdown)

  def test_poll_server_restart(self):
    restarts = self.mocked_bot_restart.expect()
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "bot_restart",
            "message": "Please restart now",
          }
        ),
      ]
    )
    self.poll_once()
    self.assertEqual("Please restart now", self.bot.pending_bot_restart)
    self.assertTrue(restarts)

  def test_poll_server_reboot(self):
    reboots = self.mocked_host_reboot.expect()
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "host_reboot",
            "message": "Please die now",
          }
        ),
      ]
    )
    self.poll_once()
    self.assertEqual("Please die now", self.bot.pending_host_reboot)
    self.assertTrue(reboots)

  def test_rbe_mode_idle(self):
    self.mock_rbe_worker_properties()

    # Switches into the RBE mode, creates and polls the session. Gets nothing.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          }
        ),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(),
      ]
    )
    self.poll_once()

    # Wants to report the idle status to Swarming right away. Also polls RBE
    # as always.
    self.assertTrue(self.loop_state._swarming_poll_timer.firing)
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          },
          rbe_idle=True,
          sleep_streak=1,
        ),
        self.expected_rbe_update_request(blocking=True),
      ]
    )
    self.poll_once()

    # Does a bunch of RBE polls until it is time to poll Swarming again. The
    # exact number depends on sleep timings (which are all mocked in the test).
    polls = 0
    while not self.loop_state._swarming_poll_timer.firing:
      self.assertTrue(self.loop_state._rbe_poll_timer.firing)
      polls += 1
      self.expected_requests(
        [
          self.expected_rbe_update_request(blocking=True),
        ]
      )
      self.poll_once()
    self.assertEqual(polls, 9)

    # Reports the idle state again, but gets the Swarming command to terminate.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "terminate",
            "task_id": "terminate-id",
          },
          rbe_idle=True,
          sleep_streak=11,
        ),
        self.expected_rbe_update_request("BOT_TERMINATING", blocking=True),
        self.expected_task_update_request("terminate-id"),
      ]
    )
    self.poll_once()

    # When the bot shuts down, rbe_disable doesn't do anything, since the
    # session is already closed.
    self.loop_state.rbe_disable(remote_client.RBESessionStatus.BOT_TERMINATING)

  def test_rbe_mode_rbe_termination(self):
    self.mock_rbe_worker_properties()

    # Switches into the RBE mode, creates and polls the session. Gets nothing.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          }
        ),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(),
      ]
    )
    self.poll_once()

    # Polls RBE and gets an RBE termination request.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          },
          rbe_idle=True,
          sleep_streak=1,
        ),
        self.expected_rbe_update_request(
          status_out="BOT_TERMINATING", blocking=True
        ),
      ]
    )
    self.poll_once()

    # Wanting to terminate now.
    self.assertEqual("Terminated by RBE", self.bot.pending_bot_shutdown)
    self.assertTrue(self.loop_state._rbe_termination_pending)

    # When the bot shuts down it acknowledges the session is terminating and
    # posts the bot_shutdown event.
    self.expected_requests(
      [
        self.expect_bot_event_request("bot_shutdown", "Terminated by RBE"),
        self.expected_rbe_update_request("BOT_TERMINATING", blocking=True),
      ]
    )
    self.loop_state.on_bot_exit("exit")

  def test_rbe_mode_idle_dimensions_change(self):
    # Switches into the RBE mode, creates and polls the session. Gets nothing.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          }
        ),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(),
      ]
    )
    self.poll_once()

    # Wants to report the idle status to Swarming right away. Also polls RBE
    # as always.
    self.assertTrue(self.loop_state._swarming_poll_timer.firing)
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          },
          rbe_idle=True,
          sleep_streak=1,
        ),
        self.expected_rbe_update_request(blocking=True),
      ]
    )
    self.poll_once()

    # Swarming is scheduled to be called at some later time.
    self.assertFalse(self.loop_state._swarming_poll_timer.firing)

    # Dimensions suddenly change.
    self.attributes["dimensions"]["extra"] = ["1"]

    # Swarming should be called right away (followed by an RBE poll).
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          },
          rbe_idle=True,
          sleep_streak=2,
        ),
        self.expected_rbe_update_request(blocking=True),
      ]
    )
    self.poll_once()

    # Swarming is again scheduled to be called at some later time.
    self.assertFalse(self.loop_state._swarming_poll_timer.firing)

  def test_rbe_mode_failing_swarming_poll(self):
    self.mock_rbe_worker_properties()

    # Switches into the RBE mode, creates and polls the session. Gets nothing.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          }
        ),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(),
      ]
    )
    self.poll_once()

    # Expected number of loops before we give up on RBE timer. This is a
    # function of mocked timers and the timeout value (currently 20 min).
    # The value was obtained experimentally.
    expected_cycles = 120

    # Wants to report the idle status to Swarming, but horribly fails,
    # repeatedly. Up to some number of attempts.
    polls = 0
    swarming_polls = 0
    while polls < expected_cycles:
      polls += 1
      reqs = []
      if self.loop_state._swarming_poll_timer.firing:
        swarming_polls += 1
        reqs.append(self.expected_poll_request(None))
      if polls != expected_cycles:
        reqs.append(self.expected_rbe_update_request(blocking=True))
      self.expected_requests(reqs)
      self.poll_once()

    # How many times we called /poll. This is less that `expected_cycles`
    # because we do exponential backoff (while still constantly calling
    # RBE update).
    self.assertEqual(swarming_polls, 19)

    # After this point only Swarming timer is ticking.
    self.assertIsNone(self.loop_state._rbe_poll_timer)

    # Run one failing cycle to confirm RBE is not called.
    self.expected_requests([self.expected_poll_request(None)])
    self.poll_once()

    # Once Swarming fixes itself, we call RBE right away again.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          }
        ),
        self.expected_rbe_update_request(blocking=True),
      ]
    )
    self.poll_once()

  def test_rbe_mode_swarming_task(self):
    self.mocked_run_manifest.expect()
    self.mocked_clean_cache.expect()

    # Switches into the RBE mode, creates and polls the session. Gets nothing.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          }
        ),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(),
      ]
    )
    self.poll_once()

    # Reports the idle status to Swarming right away but suddenly gets a task.
    # This forces the bot to shutdown the session.
    self.assertTrue(self.loop_state._swarming_poll_timer.firing)
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "run",
            "manifest": {
              "task_id": "task-id",
            },
          },
          rbe_idle=True,
          sleep_streak=1,
        ),
        self.expected_rbe_update_request("BOT_TERMINATING", blocking=True),
      ]
    )
    self.poll_once()

    # On the next poll the bot is still in the Swarming mode.
    self.assertTrue(self.loop_state._swarming_poll_timer.firing)
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "sleep",
            "duration": 5.0,
          }
        ),
      ]
    )
    self.poll_once()

    # On the next poll opens a new RBE session.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_1",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          }
        ),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(blocking=True),
      ]
    )
    self.poll_once()

  def test_rbe_mode_unhealthy_session(self):
    self.mock(self.loop_state, "report_exception", lambda *_args: None)

    # Switches into the RBE mode. Tries to open a session and fails.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          }
        ),
        self.expected_rbe_create_request(fail=True),
      ]
    )
    self.poll_once()

    # This is recognized as an error.
    self.assertEqual(self.loop_state._rbe_consecutive_errors, 1)

    # On the next poll tries to open the session again. It succeeds, but then
    # the poll reports the session is gone.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          }
        ),
        self.expected_rbe_create_request(),  # resets cons. errors
        self.expected_rbe_update_request(
          status_out="BOT_TERMINATING", blocking=True
        ),
      ]
    )
    self.poll_once()

    # This is also recognized as an error.
    self.assertEqual(self.loop_state._rbe_consecutive_errors, 1)

    # Termination doesn't do anything, there's no session.
    self.loop_state.rbe_disable(remote_client.RBESessionStatus.BOT_TERMINATING)

  def test_rbe_mode_switching_instance(self):
    # Switches into the RBE mode, creates and polls the session. Gets nothing.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          }
        ),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(),
      ]
    )
    self.poll_once()

    # Wants to report it as idle, but suddenly told to use another instance.
    # Closes the old session and opens the new one.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_1",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          },
          rbe_idle=True,
          sleep_streak=1,
        ),
        self.expected_rbe_update_request("BOT_TERMINATING", blocking=True),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(blocking=True),
      ]
    )
    self.poll_once()

  def test_rbe_mode_handling_noop_leases(self):
    finished = []
    self.mock(
      self.loop_state,
      "on_task_completed",
      lambda success, is_real_task=True: finished.append(
        (success, is_real_task)
      ),
    )

    # Switches into the RBE mode, creates and polls the session. Gets a lease
    # right away.
    cur_lease_id = 0
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          }
        ),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(
          lease_out={
            "id": "lease-%d" % cur_lease_id,
            "payload": {"noop": True},
            "state": "PENDING",
          }
        ),
      ]
    )
    self.poll_once()

    # Did something.
    self.assertEqual(finished, [(True, False)])
    self.assertFalse(self.loop_state.idle)

    # Keeps spinning finishing leases back to back until it is time to call
    # Swarming to see what to do next.
    while not self.loop_state._swarming_poll_timer.firing:
      self.assertTrue(self.loop_state._rbe_poll_timer.firing)
      self.assertEqual(len(finished), cur_lease_id + 1)
      self.assertFalse(self.loop_state.idle)
      self.expected_requests(
        [
          self.expected_rbe_update_request(
            lease_in={
              "id": "lease-%d" % cur_lease_id,
              "result": {},
              "state": "COMPLETED",
            },
            lease_out={
              "id": "lease-%d" % (cur_lease_id + 1),
              "payload": {"noop": True},
              "state": "PENDING",
            },
          ),
        ]
      )
      self.poll_once()
      cur_lease_id += 1

    # This number depends on mocked sleep timings.
    self.assertEqual(cur_lease_id, 9)

    # Tells Swarming the bot is busy doing RBE leases. Also reports the result
    # of the last lease and gets the next one.
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          },
          rbe_idle=False,
          sleep_streak=0,
        ),
        self.expected_rbe_update_request(
          lease_in={
            "id": "lease-%d" % cur_lease_id,
            "result": {},
            "state": "COMPLETED",
          },
          lease_out={
            "id": "lease-%d" % (cur_lease_id + 1),
            "payload": {"noop": True},
            "state": "PENDING",
          },
        ),
      ]
    )
    self.poll_once()
    cur_lease_id += 1

    # Finally RBE tells there are no more leases.
    self.expected_requests(
      [
        self.expected_rbe_update_request(
          lease_in={
            "id": "lease-%d" % cur_lease_id,
            "result": {},
            "state": "COMPLETED",
          },
        ),
      ]
    )
    self.poll_once()

    # The bot is idle now and want to report this to Swarming ASAP.
    self.assertTrue(self.loop_state.idle)
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": False,
              "sleep": 0.0,
            },
          },
          rbe_idle=True,
          sleep_streak=1,
        ),
        self.expected_rbe_update_request(blocking=True),
      ]
    )
    self.poll_once()

  def expected_rbe_poll_and_claim(self, lease_id, claim_resp, blocking=False):
    return [
      self.expected_poll_request(
        {
          "cmd": "rbe",
          "rbe": {
            "instance": "instance",
            "hybrid_mode": False,
            "sleep": 0.0,
          },
        }
      ),
      self.expected_rbe_create_request(),
      self.expected_rbe_update_request(
        blocking=blocking,
        lease_out={
          "id": lease_id,
          "payload": {
            "task_id": "some-task-id",
            "task_to_run_shard": 5,
            "task_to_run_id": 6,
          },
          "state": "PENDING",
        },
      ),
      self.expected_claim_request(lease_id, "some-task-id", 5, 6, claim_resp),
    ]

  def test_rbe_mode_claim_skip(self):
    finished = []
    self.mock(self.loop_state, "on_task_completed", finished.append)

    # Switches into the RBE mode, creates and polls the session. Gets a lease
    # right away, proceeds to claiming it, discovers it should be skipped.
    self.expected_requests(
      self.expected_rbe_poll_and_claim(
        "lease-id",
        {
          "cmd": "skip",
          "reason": "Just skip",
        },
      )
    )
    self.poll_once()

    # On the next cycle reports the lease was skipped.
    self.expected_requests(
      [
        self.expected_rbe_update_request(
          lease_in={
            "id": "lease-id",
            "result": {"skip_reason": "Just skip"},
            "state": "COMPLETED",
          },
        ),
      ]
    )
    self.poll_once()

    # This doesn't count as a completed task.
    self.assertFalse(finished)

  def test_rbe_mode_claim_terminate(self):
    # Switches into the RBE mode, creates and polls the session. Gets a lease
    # right away, proceeds to claiming it, discovers it is termination, executes
    # it.
    self.expected_requests(
      self.expected_rbe_poll_and_claim(
        "lease-id",
        {
          "cmd": "terminate",
          "task_id": "terminate-id",
        },
      )
      + [self.expected_task_update_request("terminate-id")]
    )
    self.poll_once()

    # Stopped now.
    self.assertTrue(self.bot.pending_bot_shutdown)

    # On shutdown reports the reservation as completed.
    self.expected_requests(
      [
        self.expected_rbe_update_request(
          status_in="BOT_TERMINATING",
          lease_in={
            "id": "lease-id",
            "result": {},
            "state": "COMPLETED",
          },
          blocking=True,
        ),
      ]
    )
    self.loop_state.rbe_disable(remote_client.RBESessionStatus.BOT_TERMINATING)

  def test_rbe_mode_claim_run(self):
    def run_manifest(_botobj, _manifest, rbe_session):
      rbe_session.finish_active_lease({})
      return True

    ran = self.mocked_run_manifest.expect(run_manifest)

    finished = []
    self.mock(self.loop_state, "on_task_completed", finished.append)

    # Switches into the RBE mode, creates and polls the session. Gets a lease
    # right away, proceeds to claiming it, discovers it is a real task, executes
    # it.
    self.expected_requests(
      self.expected_rbe_poll_and_claim(
        "lease-id",
        {
          "cmd": "run",
          "manifest": {"fake": "manifest"},
        },
      )
    )
    self.poll_once()

    # Ran the task.
    self.assertEqual(ran, [{"fake": "manifest"}])
    self.assertEqual(finished, [True])

    # Reports the lease is finished on completion.
    self.expected_requests(
      [
        self.expected_rbe_update_request(
          lease_in={
            "id": "lease-id",
            "result": {},
            "state": "COMPLETED",
          },
        ),
      ]
    )
    self.poll_once()

  def test_rbe_mode_claim_and_crash(self):
    def run_manifest(_botobj, _manifest, _rbe_session):
      raise Exception("BOOM")

    self.mocked_run_manifest.expect(run_manifest)

    self.mock(
      self.loop_state,
      "on_task_completed",
      lambda _: self.fail("must not be called"),
    )

    errors = []
    self.mock(self.bot, "post_error", errors.append)

    # Switches into the RBE mode, creates and polls the session. Gets a lease
    # right away, proceeds to claiming it, discovers it is a real task, tries to
    # execute it and blows up due to a Swarming bot bug.
    self.expected_requests(
      self.expected_rbe_poll_and_claim(
        "lease-id",
        {
          "cmd": "run",
          "manifest": {"fake": "manifest"},
        },
      )
    )
    try:
      self.poll_once()
    except Exception as exc:
      self.assertEqual(str(exc), "BOOM")

    # Reports the lease as abandoned.
    self.expected_requests(
      [
        self.expected_rbe_update_request(
          lease_in={
            "id": "lease-id",
            "result": {
              "bot_internal_error": "Bot crashed before finishing the lease",
            },
            "state": "COMPLETED",
          },
        ),
      ]
    )
    self.poll_once()

    # Reports the error.
    self.assertEqual(errors, ["Orphaned RBE lease, bot loop crashing?"])

  def test_hybrid_mode_idle(self):
    # Starting in hybrid mode, polling Swarming next.
    self.prep_hybrid_mode(
      {
        "instance": "instance_0",
        "hybrid_mode": True,
        "sleep": 1.0,
      }
    )

    # Makes a forced Swarming poll, gets nothing. Opens an RBE session and makes
    # maintenance poll.
    self.assertEqual(self.loop_state._next_scheduler, "swarming")
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": True,
              "sleep": 5.0,
            },
          },
          force=True,
        ),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(status_in="MAINTENANCE"),
      ]
    )
    self.poll_once()
    self.assertEqual(self.loop_state._consecutive_idle_cycles, 0)

    # The next poll is from RBE scheduler. Makes a non-forced Swarming poll,
    # gets nothing. Makes a full RBE poll.
    self.assertEqual(self.loop_state._next_scheduler, "rbe")
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": True,
              "sleep": 10.0,
            },
          },
          rbe_idle=False,
          sleep_streak=0,
          force=False,
        ),
        self.expected_rbe_update_request(),
      ]
    )
    self.poll_once()
    self.assertEqual(self.loop_state._consecutive_idle_cycles, 1)

    # Swarming's turn again. Reports idle status now.
    self.assertEqual(self.loop_state._next_scheduler, "swarming")
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": True,
              "sleep": 5.0,
            },
          },
          rbe_idle=True,
          sleep_streak=1,
          force=True,
        ),
        self.expected_rbe_update_request(status_in="MAINTENANCE"),
      ]
    )
    self.poll_once()
    self.assertEqual(self.loop_state._consecutive_idle_cycles, 1)

  def test_hybrid_mode_swarming_scheduler_task(self):
    self.mocked_run_manifest.expect()

    finished = []
    self.mock(self.loop_state, "on_task_completed", finished.append)

    # Starting in hybrid mode, polling Swarming next.
    self.prep_hybrid_mode(
      {
        "instance": "instance_0",
        "hybrid_mode": True,
        "sleep": 1.0,
      }
    )

    # Makes a forced Swarming poll, gets a task. Nevertheless opens an RBE
    # session and makes a maintenance poll.
    self.assertEqual(self.loop_state._next_scheduler, "swarming")
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "run",
            "manifest": {
              "task_id": "some-task-id",
            },
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": True,
              "sleep": 5.0,
            },
          },
          force=True,
        ),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(status_in="MAINTENANCE"),
      ]
    )
    self.poll_once()
    self.assertEqual(self.loop_state._consecutive_idle_cycles, 0)

    # Ran the task.
    self.assertEqual(len(finished), 1)

    # The next poll is from RBE scheduler. Makes a non-forced Swarming poll,
    # gets nothing. Makes a full RBE poll.
    self.assertEqual(self.loop_state._next_scheduler, "rbe")
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": True,
              "sleep": 10.0,
            },
          },
          rbe_idle=False,
          sleep_streak=0,
          force=False,
        ),
        self.expected_rbe_update_request(),
      ]
    )
    self.poll_once()
    self.assertEqual(self.loop_state._consecutive_idle_cycles, 0)

  def test_hybrid_mode_rbe_scheduler_task(self):
    def run_manifest(_bot, _manifest, rbe_session):
      rbe_session.finish_active_lease({})
      return True

    self.mock(bot_main, "_run_manifest", run_manifest)

    finished = []
    self.mock(self.loop_state, "on_task_completed", finished.append)

    # Starting in hybrid mode, polling RBE next.
    self.prep_hybrid_mode(
      {
        "instance": "instance_0",
        "hybrid_mode": True,
        "sleep": 1.0,
      },
      "rbe",
    )

    # Makes a maintenance Swarming poll, gets nothing. Opens an RBE session and
    # makes a full poll getting a lease.
    self.assertEqual(self.loop_state._next_scheduler, "rbe")
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": True,
              "sleep": 5.0,
            },
          },
          force=False,
        ),
        self.expected_rbe_create_request(),
        self.expected_rbe_update_request(
          lease_out={
            "id": "lease-id",
            "payload": {
              "task_id": "some-task-id",
              "task_to_run_shard": 5,
              "task_to_run_id": 6,
            },
            "state": "PENDING",
          }
        ),
        self.expected_claim_request(
          "lease-id",
          "some-task-id",
          5,
          6,
          {
            "cmd": "run",
            "manifest": {"fake": "manifest"},
          },
        ),
      ]
    )
    self.poll_once()
    self.assertEqual(self.loop_state._consecutive_idle_cycles, 0)

    # Ran the task.
    self.assertEqual(len(finished), 1)

    # The next poll is from Swarming scheduler. Still making a maintenance poll
    # of RBE, reporting the result of the previously executed lease.
    self.assertEqual(self.loop_state._next_scheduler, "swarming")
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "rbe",
            "rbe": {
              "instance": "instance_0",
              "hybrid_mode": True,
              "sleep": 10.0,
            },
          },
          rbe_idle=False,
          sleep_streak=0,
          force=True,
        ),
        self.expected_rbe_update_request(
          status_in="MAINTENANCE",
          lease_in={
            "id": "lease-id",
            "result": {},
            "state": "COMPLETED",
          },
        ),
      ]
    )
    self.poll_once()
    self.assertEqual(self.loop_state._consecutive_idle_cycles, 0)

  def test_hybrid_mode_update(self):
    self.mocked_download_bot.expect(
      lambda _bot, version: "downloaded_%s.zip" % version,
    )
    restarts = self.mocked_bot_restart.expect()

    # Starting in hybrid mode, polling RBE next.
    self.prep_hybrid_mode(
      {
        "instance": "instance_0",
        "hybrid_mode": True,
        "sleep": 1.0,
      },
      "rbe",
    )

    # Immediately gets `update` command. Does NOT open an RBE session.
    self.assertEqual(self.loop_state._next_scheduler, "rbe")
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "update",
            "version": "123",
          },
          force=False,
        ),
      ]
    )
    self.poll_once()

    # Updated and restarted.
    self.assertEqual(restarts, ["downloaded_123.zip"])

  def _mock_popen(
    self,
    returncode=0,
    exit_code=0,
    expected_auth_params_json=None,
    expected_session_json=None,
    internal_error=None,
    internal_error_reported=False,
  ):
    result = {
      "exit_code": exit_code,
      "internal_error": internal_error,
      "internal_error_reported": internal_error_reported,
      "version": 3,
    }

    class Popen(object):
      def __init__(
        self2, cmd, detached, cwd, env, stdout, stderr, stdin, **kwargs
      ):
        self2.returncode = None
        self2._out_file = os.path.join(
          self.root_dir, "w", "task_runner_out.json"
        )
        cmd = cmd[:]
        expected = [
          sys.executable,
          bot_main.THIS_FILE,
          "task_runner",
          "--swarming-server",
          self.url,
          "--in-file",
          os.path.join(self.root_dir, "w", "task_runner_in.json"),
          "--out-file",
          self2._out_file,
          "--cost-usd-hour",
          "3600.0",
          "--start",
          "100.0",
        ]

        self.assertEqual(cmd[: len(expected)], expected)
        del cmd[: len(expected)]

        # After than there may be --bot-file and --auth-params-file. Then --
        # will be used to mark the separation of flags meant to be sent to
        # run_isolated.
        while cmd and cmd[0] != "--":
          flag = cmd.pop(0)
          self.assertIn(
            flag, ("--bot-file", "--auth-params-file", "--session-state-file")
          )
          with open(cmd[0], "rb") as f:
            body = f.read()
          cmd.pop(0)
          if flag == "--bot-file":
            self.assertEqual(b"", body)
          if flag == "--auth-params-file" and expected_auth_params_json:
            self.assertEqual(expected_auth_params_json, json.loads(body))
          if flag == "--session-state-file" and expected_session_json:
            self.assertEqual(expected_session_json, json.loads(body))

        self.assertEqual(True, detached)
        self.assertEqual(self.bot.base_dir, cwd)
        self.assertEqual("24", env["SWARMING_TASK_ID"])
        self.assertTrue(stdout)
        self.assertEqual(subprocess42.STDOUT, stderr)
        self.assertEqual(subprocess42.PIPE, stdin)
        if sys.platform == "win32":
          creationflags = kwargs["creationflags"]
          self.assertEqual(subprocess42.CREATE_NEW_CONSOLE, creationflags)
        else:
          close_fds = kwargs["close_fds"]
          self.assertTrue(close_fds)

      def wait(self2, timeout=None):
        self2.returncode = returncode
        with open(self2._out_file, "w") as f:
          json.dump(result, f)
        return 0

    self.mock(subprocess42, "Popen", Popen)
    return result

  def test_run_manifest(self):
    self.mock(bot_main, "_post_error_task", self.print_err_and_fail)

    def call_hook(_chained, botobj, name, *args):
      if name == "on_after_task":
        failure, internal_failure, dimensions, summary = args
        self.assertEqual(self.attributes["dimensions"], botobj.dimensions)
        self.assertEqual(False, failure)
        self.assertEqual(False, internal_failure)
        self.assertEqual({"os": "Amiga", "pool": "default"}, dimensions)
        self.assertEqual(result, summary)

    self.mock(bot_main, "_call_hook", call_hook)
    result = self._mock_popen(
      expected_session_json={
        "session_id": "fake-session-id",
        "session_token": "fake-session-token",
        "rbe_session": None,
      }
    )

    manifest = {
      "command": ["echo", "hi"],
      "dimensions": {"os": "Amiga", "pool": "default"},
      "grace_period": 30,
      "hard_timeout": 60,
      "io_timeout": None,
      "host": "https://localhost:3",
      "task_id": "24",
    }
    self.assertEqual(self.root_dir, self.bot.base_dir)
    self.mocked_run_manifest.unmocked(self.bot, manifest, None)

  def test_run_manifest_with_auth_headers(self):
    self.make_bot(auth_headers_cb=lambda: ({"A": "a"}, time.time() + 3600))

    self.mock(bot_main, "_post_error_task", self.print_err_and_fail)

    def call_hook(_chained, botobj, name, *args):
      if name == "on_after_task":
        failure, internal_failure, dimensions, summary = args
        self.assertEqual(self.attributes["dimensions"], botobj.dimensions)
        self.assertEqual(False, failure)
        self.assertEqual(False, internal_failure)
        self.assertEqual({"os": "Amiga", "pool": "default"}, dimensions)
        self.assertEqual(result, summary)

    self.mock(bot_main, "_call_hook", call_hook)
    result = self._mock_popen(
      expected_auth_params_json={
        "bot_id": FAKE_BOT_ID,
        "task_id": "24",
        "swarming_http_headers": {"A": "a"},
        "swarming_http_headers_exp": int(time.time() + 3600),
        "bot_service_account": "none",
        "system_service_account": "robot@example.com",  # as in task manifest
        "task_service_account": "bot",
      }
    )

    manifest = {
      "command": ["echo", "hi"],
      "dimensions": {"os": "Amiga", "pool": "default"},
      "grace_period": 30,
      "hard_timeout": 60,
      "io_timeout": None,
      "host": "https://localhost:3",
      "service_accounts": {
        "system": {"service_account": "robot@example.com"},
        "task": {"service_account": "bot"},
      },
      "task_id": "24",
    }
    self.assertEqual(self.root_dir, self.bot.base_dir)
    self.mocked_run_manifest.unmocked(self.bot, manifest, None)

  def test_run_manifest_with_rbe(self):
    self.mock(bot_main, "_post_error_task", self.print_err_and_fail)

    rbe_session = remote_client.RBESession(
      self.bot.remote, "rbe-instance", "bot_version", None, "session-id"
    )
    rbe_session._active_lease = remote_client.RBELease(
      "id", remote_client.RBELeaseState.ACTIVE
    )
    rbe_results = []
    self.mock(
      rbe_session,
      "finish_active_lease",
      lambda res, **_kwargs: rbe_results.append(res),
    )

    self._mock_popen(
      expected_session_json={
        "session_id": "fake-session-id",
        "session_token": "fake-session-token",
        "rbe_session": rbe_session.to_dict(),
      }
    )

    manifest = {
      "command": ["echo", "hi"],
      "dimensions": {"os": "Amiga", "pool": "default"},
      "grace_period": 30,
      "hard_timeout": 60,
      "io_timeout": None,
      "host": "https://localhost:3",
      "task_id": "24",
    }
    self.assertEqual(self.root_dir, self.bot.base_dir)
    self.mocked_run_manifest.unmocked(self.bot, manifest, rbe_session)

    self.assertTrue(rbe_results)

  def test_run_manifest_task_failure(self):
    self.mock(bot_main, "_post_error_task", self.print_err_and_fail)

    def call_hook(_chained, _botobj, name, *args):
      if name == "on_after_task":
        failure, internal_failure, dimensions, summary = args
        self.assertEqual(True, failure)
        self.assertEqual(False, internal_failure)
        self.assertEqual({"pool": "default"}, dimensions)
        self.assertEqual(result, summary)

    self.mock(bot_main, "_call_hook", call_hook)
    result = self._mock_popen(exit_code=1)

    manifest = {
      "command": ["echo", "hi"],
      "dimensions": {"pool": "default"},
      "grace_period": 30,
      "hard_timeout": 60,
      "io_timeout": 60,
      "task_id": "24",
    }
    self.mocked_run_manifest.unmocked(self.bot, manifest, None)

  def test_run_manifest_internal_failure(self):
    posted = []
    self.mock(bot_main, "_post_error_task", lambda *args: posted.append(args))

    def call_hook(_chained, _botobj, name, *args):
      if name == "on_after_task":
        failure, internal_failure, dimensions, summary = args
        self.assertEqual(False, failure)
        self.assertEqual(True, internal_failure)
        self.assertEqual({"pool": "default"}, dimensions)
        self.assertEqual(result, summary)

    self.mock(bot_main, "_call_hook", call_hook)
    result = self._mock_popen(returncode=1)

    manifest = {
      "command": ["echo", "hi"],
      "dimensions": {"pool": "default"},
      "grace_period": 30,
      "hard_timeout": 60,
      "io_timeout": 60,
      "task_id": "24",
    }
    self.mocked_run_manifest.unmocked(self.bot, manifest, None)
    expected = [(self.bot, "Execution failed: internal error (1).", "24")]
    self.assertEqual(expected, posted)

  def test_run_manifest_internal_error_reported(self):
    posted = []
    self.mock(bot_main, "_post_error_task", lambda *args: posted.append(args))

    def call_hook(_chained, _botobj, name, *args):
      if name == "on_after_task":
        failure, internal_failure, dimensions, summary = args
        self.assertEqual(False, failure)
        self.assertEqual(True, internal_failure)
        self.assertEqual({"pool": "default"}, dimensions)
        self.assertEqual(result, summary)

    self.mock(bot_main, "_call_hook", call_hook)
    result = self._mock_popen(
      returncode=0,
      internal_error="there is an error",
      internal_error_reported=True,
    )

    manifest = {
      "command": ["echo", "hi"],
      "dimensions": {"pool": "default"},
      "grace_period": 30,
      "hard_timeout": 60,
      "io_timeout": 60,
      "task_id": "24",
    }
    self.mocked_run_manifest.unmocked(self.bot, manifest, None)

  def test_run_manifest_exception(self):
    posted = []

    def post_error_task(botobj, msg, task_id):
      posted.append((botobj, msg.splitlines()[0], task_id))

    self.mock(bot_main, "_post_error_task", post_error_task)

    def call_hook(_chained, _botobj, name, *args):
      if name == "on_after_task":
        failure, internal_failure, dimensions, summary = args
        self.assertEqual(False, failure)
        self.assertEqual(True, internal_failure)
        self.assertEqual({"pool": "default"}, dimensions)
        self.assertEqual({}, summary)

    self.mock(bot_main, "_call_hook", call_hook)

    def raiseOSError(*_a, **_k):
      raise OSError("Dang")

    self.mock(subprocess42, "Popen", raiseOSError)

    manifest = {
      "command": ["echo", "hi"],
      "dimensions": {"pool": "default"},
      "grace_period": 30,
      "hard_timeout": 60,
      "io_timeout": None,
      "task_id": "24",
    }
    self.mocked_run_manifest.unmocked(self.bot, manifest, None)
    expected = [(self.bot, "Internal exception occurred: Dang", "24")]
    self.assertEqual(expected, posted)

  def test_download_bot(self):
    # Mock the file to download in the temporary directory.
    self.mock(
      bot_main, "THIS_FILE", os.path.join(self.root_dir, "swarming_bot.1.zip")
    )
    new_zip = os.path.join(self.root_dir, "swarming_bot.2.zip")
    # This is necessary otherwise zipfile will crash.
    self.mock(time, "time", lambda: 1400000000)

    def url_retrieve(f, url, headers=None, timeout=None):
      self.assertEqual(
        "https://localhost:1/swarming/api/v1/bot/bot_code/123", url
      )
      self.assertEqual(new_zip, f)
      self.assertEqual(
        {
          "Cookie": "GOOGAPPUID=42",
          "X-Luci-Swarming-Bot-ID": FAKE_BOT_ID,
        },
        headers,
      )
      self.assertEqual(remote_client.NET_CONNECTION_TIMEOUT_SEC, timeout)
      # Create a valid zip that runs properly.
      with zipfile.ZipFile(f, "w") as z:
        z.writestr("__main__.py", 'print("hi")')
      return True

    self.mock(net, "url_retrieve", url_retrieve)
    self.assertEqual(
      new_zip, self.mocked_download_bot.unmocked(self.bot, "123")
    )

  def test_main(self):

    def check(x):
      self.assertEqual(logging.WARNING, x)

    self.mock(logging_utils, "set_console_level", check)

    one_shot_values = []

    def run_bot(error):
      self.assertIsNone(error)
      one_shot_values.append(os.environ.get(bot_main.ONE_SHOT_ENV))
      return 0

    self.mock(bot_main, "_run_bot", run_bot)

    class Singleton(object):
      def acquire(self2):
        return True

      def release(self2):
        self.fail()

    self.mock(bot_main, "SINGLETON", Singleton())

    self.assertEqual(0, bot_main.main([]))
    self.assertEqual(0, bot_main.main(["--one-shot"]))
    self.assertEqual(0, bot_main.main([]))
    self.assertEqual([None, "1", "1"], one_shot_values)

  def test_update_lkgbc(self):
    # Create LKGBC with a timestamp from 1h ago.
    lkgbc = os.path.join(self.bot.base_dir, "swarming_bot.zip")
    with open(lkgbc, "wb") as f:
      f.write(b"a")
    past = time.time() - 60 * 60
    os.utime(lkgbc, (past, past))

    cur = os.path.join(self.bot.base_dir, "swarming_bot.1.zip")
    with open(cur, "wb") as f:
      f.write(b"ab")
    self.mock(bot_main, "THIS_FILE", cur)

    self.assertEqual(True, self.orig_update_lkgbc(self.bot))
    with open(lkgbc, "rb") as f:
      self.assertEqual(b"ab", f.read())


class TestBotNotMocked(TestBotBase):
  def test_bot_restart(self):
    calls = []

    def exec_python(args):
      calls.append(args)
      return 23

    self.mock(bot_main.common, "exec_python", exec_python)

    class Popen(object):
      def __init__(self2, cmd, cwd, stdin, stdout, stderr, detached, **kwargs):
        self2.returncode = None
        expected = [sys.executable, bot_main.THIS_FILE, "is_fine"]
        self.assertEqual(expected, cmd)
        self.assertEqual(self.root_dir, cwd)
        self.assertEqual(subprocess42.PIPE, stdin)
        self.assertEqual(subprocess42.PIPE, stdout)
        self.assertEqual(subprocess42.STDOUT, stderr)
        self.assertEqual(True, detached)
        if sys.platform == "win32":
          creationflags = kwargs["creationflags"]
          self.assertEqual(subprocess42.CREATE_NEW_CONSOLE, creationflags)
        else:
          close_fds = kwargs["close_fds"]
          self.assertTrue(close_fds)

      def communicate(self2):
        self2.returncode = 0
        return "", None

    self.mock(subprocess42, "Popen", Popen)

    self.mock(time, "sleep", lambda _: None)
    self.mock(self.bot, "post_event", lambda *_args: None)

    with self.assertRaises(SystemExit) as e:
      self.mocked_bot_restart.unmocked(self.bot, bot_main.THIS_FILE)
    self.assertEqual(23, e.exception.code)

    expected = [bot_main.THIS_FILE, "start_slave", "--survive"]
    self.assertEqual([expected], calls)

  def test_cleanup_bot_directory_preserves_vpython_specs(self):
    for name in (
      ".vpython3",
      "vpython.toml",
      "vpython.toml.uv.lock",
      "swarming_bot.zip",
      "unexpected.txt",
    ):
      with open(os.path.join(self.root_dir, name), "w") as f:
        f.write("data")

    bot_main._cleanup_bot_directory(self.bot)

    remaining = sorted(os.listdir(self.root_dir))
    self.assertEqual(
      [
        "swarming_bot.zip",
        "vpython.toml",
        "vpython.toml.uv.lock",
      ],
      remaining,
    )


class TestRBEWorkerProperties(TestBotBase):
  def test_works(self):
    self.mock(
      gce,
      "get_metadata",
      lambda: {
        "instance": {
          "attributes": {
            "pool_id": "rbe-pool-id",
            "pool_version": "rbe-pool-version",
          },
        },
      },
    )
    props = bot_main._get_rbe_worker_properties()
    self.assertEqual(
      props.to_dict(),
      {"pool_id": "rbe-pool-id", "pool_version": "rbe-pool-version"},
    )


class TestValidateDimensions(unittest.TestCase):
  def test_works(self):
    cases = [
      ({}, None),
      ({"id": ["a", "b"], "stuff": ("c",)}, None),
      (None, "not a dict"),
      ([], "not a dict"),
      ({1: ["a"]}, "bad dimension key 1: not a string"),
      ({"a": "b"}, "bad value for key 'a' (not a list or a tuple): 'b'"),
      ({"a": [b"blob"]}, "bad value for key 'a' (not a string): b'blob'"),
    ]
    for dims, err in cases:
      self.assertEqual(bot_main._validate_dimensions(dims), err)


class TestRedactPollResponse(TestBotBase):
  def test_redact_poll_param(self):
    manifest = {
      "task_id": "123",
      "secret_bytes": "c2VjcmV0X2J5dGVz",
      "resultdb": {
        "hostname": "results.api.cr.dev",
        "current_invocation": {
          "name": "invocations/123",
          "update_token": "rdb-secret-token",
        },
      },
    }

    # Tuple form returned by RemoteClientNative.poll() for cmd == "run".
    redacted_tuple = bot_main._redact_poll_param("run", (manifest, None))
    self.assertEqual(redacted_tuple[0]["secret_bytes"], "<REDACTED>")
    self.assertEqual(
      redacted_tuple[0]["resultdb"]["current_invocation"]["update_token"],
      "<REDACTED>",
    )
    self.assertIsNone(redacted_tuple[1])

    # Dict form containing a nested "manifest" key.
    param_dict = {"manifest": manifest, "rbe": None}
    redacted_dict = bot_main._redact_poll_param("run", param_dict)
    self.assertEqual(redacted_dict["manifest"]["secret_bytes"], "<REDACTED>")
    self.assertEqual(
      redacted_dict["manifest"]["resultdb"]["current_invocation"][
        "update_token"
      ],
      "<REDACTED>",
    )

    # Non-run commands pass through unchanged.
    self.assertEqual(bot_main._redact_poll_param("sleep", 15), 15)

    # Original manifest must not be mutated.
    self.assertEqual(manifest["secret_bytes"], "c2VjcmV0X2J5dGVz")
    self.assertEqual(
      manifest["resultdb"]["current_invocation"]["update_token"],
      "rdb-secret-token",
    )

  def test_swarming_poll_redacts_secrets_in_logs(self):
    self.make_bot()
    manifest = {
      "task_id": "task-1",
      "secret_bytes": "c2VjcmV0X2J5dGVz",
      "resultdb": {
        "hostname": "results.api.cr.dev",
        "current_invocation": {
          "name": "invocations/1",
          "update_token": "rdb-secret-token",
        },
      },
    }
    self.expected_requests(
      [
        self.expected_poll_request(
          {
            "cmd": "run",
            "manifest": manifest,
          }
        ),
      ]
    )
    with self.assertLogs(level=logging.DEBUG) as cm:
      cmd, param = self.loop_state.swarming_poll(force=False)

    self.assertEqual(cmd, "run")
    # Returned manifest must remain unredacted for execution.
    self.assertEqual(param[0]["secret_bytes"], "c2VjcmV0X2J5dGVz")
    self.assertEqual(
      param[0]["resultdb"]["current_invocation"]["update_token"],
      "rdb-secret-token",
    )
    logged = "\n".join(cm.output)
    self.assertIn("Swarming poll response:", logged)
    self.assertNotIn("c2VjcmV0X2J5dGVz", logged)
    self.assertNotIn("rdb-secret-token", logged)
    self.assertIn("<REDACTED>", logged)


if __name__ == "__main__":
  fix_encoding.fix_encoding()
  logging.basicConfig(
    level=logging.DEBUG if "-v" in sys.argv else logging.CRITICAL
  )
  unittest.main()
