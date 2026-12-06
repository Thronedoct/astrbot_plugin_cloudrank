import importlib
import asyncio
import multiprocessing
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parent))
plugin = importlib.import_module(f"{ROOT.name}.main")
history = importlib.import_module(f"{ROOT.name}.wordcloud_core.history_manager")
CRON_PROMPT = (
    "CRON JOB CONTEXT The following object describes the scheduled task that triggered you "
    "You are now responding to a scheduled task"
)


def onebot(name):
    return Mock(meta=Mock(return_value=SimpleNamespace(name="aiocqhttp", id=name)))


def make_bot(manager):
    bot = plugin.WordCloudPlugin.__new__(plugin.WordCloudPlugin)
    bot.debug_mode = False
    bot.context = SimpleNamespace(
        platform_manager=SimpleNamespace(platform_insts=[onebot("first")]),
        send_message=AsyncMock(return_value=True),
    )
    manager.context = bot.context
    bot.history_manager = manager
    bot.config = {"min_messages_for_auto_wordcloud": 1, "show_user_ranking": True}
    bot.enabled_groups = {"10001"}
    bot.wordcloud_generator = Mock()
    bot.wordcloud_generator.generate_wordcloud.return_value = ("cloud.png", Path("cloud.png"))
    return bot


def run_competing_daily_job(data_dir, start, ready, peer_ready, send_count, elapsed):
    manager = history.HistoryManager.__new__(history.HistoryManager)
    manager.get_active_sessions = AsyncMock(return_value=["first:GroupMessage:10001"])
    manager.get_messages_by_timestamp_range = AsyncMock(return_value=["hello"])
    bot = make_bot(manager)
    bot.config["show_user_ranking"] = False

    async def send(session_id, message):
        # 在另一个进程尝试投递或退出前，保持本次任务运行。
        ready.set()
        peer_ready.wait(30)
        return True

    bot.context.send_message.side_effect = send
    with (
        patch.object(plugin.constant_module, "DATA_DIR", data_dir),
        patch.object(plugin, "time", wraps=time) as clock,
    ):
        clock.time.return_value = time.time() + elapsed
        start.wait(timeout=45)
        asyncio.run(bot.daily_generate_wordcloud())
    ready.set()
    send_count.value = bot.context.send_message.await_count


class ScheduledSessionsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        engine = create_async_engine("sqlite+aiosqlite://")
        self.addAsyncCleanup(engine.dispose)
        async with engine.begin() as conn:
            await conn.run_sync(history.Base.metadata.create_all)
        sessions = async_sessionmaker(engine)
        self.manager = history.HistoryManager.__new__(history.HistoryManager)
        self.manager.db = SimpleNamespace(get_db=sessions)
        self.bot = make_bot(self.manager)
        now = int(time.time())
        async with sessions.begin() as db:
            for session, name, message in [
                ("aiocqhttp_group_10001", "old name", "first message"),
                ("first:GroupMessage:10001", "new name", "second message"),
            ]:
                db.add(history.MessageHistory(session_id=session, sender_id="member", sender_name=name,
                                              message=message, timestamp=now, is_group=True))

    async def test_framework_initializes_scheduler_once(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(plugin.StarTools, "get_data_dir", return_value=Path(tmp)),
            patch.object(plugin.WordCloudPlugin, "_ensure_resource_files"),
            patch.object(plugin.WordCloudPlugin, "_init_wordcloud_generator"),
            patch.object(plugin, "HistoryManager", return_value=self.manager),
            patch.object(plugin, "TaskScheduler"),
            patch.object(plugin.WordCloudPlugin, "_setup_scheduled_tasks") as register,
        ):
            bot = plugin.WordCloudPlugin(self.bot.context, {})
            await bot.initialize()
            await asyncio.sleep(0)
            register.assert_called_once()

    async def test_scheduled_jobs_merge_aliases_before_render_and_send(self):
        async with self.manager.db.get_db.begin() as db:
            for session, sender, name in [
                ("first:GroupMessage:10001", "10001", "System"),
                ("first:GroupMessage:10001", "astrbot", "System"),
                ("first:GroupMessage:10002", "10002", "Scheduler"),
            ]:
                db.add(history.MessageHistory(
                    session_id=session, sender_id=sender, sender_name=name,
                    message=CRON_PROMPT, timestamp=int(time.time()), is_group=False,
                ))
        with tempfile.TemporaryDirectory() as tmp, patch.object(plugin.constant_module, "DATA_DIR", tmp):
            await self.bot.daily_generate_wordcloud()
        send = self.bot.context.send_message
        self.assertEqual([call.args[0] for call in send.await_args_list], ["first:GroupMessage:10001"] * 2)
        ranking = str(send.await_args_list[1].args[1].chain[0].text)
        self.assertIn("new name 贡献: 2 条", ranking)
        self.bot.wordcloud_generator.generate_wordcloud.assert_called_once()
        self.assertEqual(self.bot.wordcloud_generator.process_texts.call_args.args[0], ["first message", "second message"])
        send.reset_mock()
        with patch.object(plugin.asyncio, "sleep", new=AsyncMock()):
            await self.bot.auto_generate_wordcloud()
        send.assert_awaited_once()
        self.assertEqual(send.await_args.args[0], "first:GroupMessage:10001")
        self.assertIn("2条消息", send.await_args.args[1].chain[0].text)
        self.assertEqual(await self.manager.get_message_count_for_days("aiocqhttp_group_10001", 7), 1)
        self.assertNotIn("first:GroupMessage:10002", await self.manager.get_active_sessions())
        self.assertEqual(await self.manager.get_message_count_today("first:GroupMessage:10001"), 1)
        self.assertEqual(await self.manager.get_todays_message_texts("first:GroupMessage:10001"), ["second message"])
        self.assertEqual(await self.manager.get_messages_by_timestamp_range(
            ["aiocqhttp_group_10001", "first:GroupMessage:10001"], 0, int(time.time()), limit=1
        ), ["first message"])

    async def test_record_message_skips_internal_events_even_with_bot_messages_enabled(self):
        self.bot.config["include_bot_messages"] = True
        with (
            patch.object(self.manager, "save_message", new=AsyncMock()) as save,
            patch.object(self.bot, "_check_natural_language_keywords", return_value=False) as check_keywords,
        ):
            for platform_name, event_kind in [("cron", None), ("aiocqhttp", "agent_wakeup")]:
                event = Mock(
                    message_str=CRON_PROMPT, event_kind=event_kind,
                    get_platform_name=lambda: platform_name,
                )
                await self.bot.record_message(event)
                self.assertEqual(event.message_str, CRON_PROMPT)
            check_keywords.assert_not_awaited()
            save.assert_not_awaited()

            message = Mock(
                message_str="I set up a scheduled task",
                event_kind="message",
                unified_msg_origin="first:GroupMessage:10001",
                get_platform_name=lambda: "aiocqhttp",
                get_group_id=lambda: "10001",
                get_sender_name=lambda: "System",
                get_messages=lambda: [],
            )
            await self.bot.record_message(message)
            check_keywords.assert_awaited_once_with(message)
            save.assert_awaited_once_with(message)

    async def test_history_retains_real_messages_that_quote_the_cron_prompt(self):
        target = "first:GroupMessage:10001"
        async with self.manager.db.get_db.begin() as db:
            for sender, name in [("member", "System"), ("member2", None)]:
                db.add(history.MessageHistory(
                    session_id=target, sender_id=sender, sender_name=name,
                    message=CRON_PROMPT, timestamp=int(time.time()), is_group=True,
                ))
        self.assertEqual(await self.manager.get_todays_message_texts(target),
                         ["second message", CRON_PROMPT, CRON_PROMPT])

    async def test_wechat_group_uses_full_id_for_both_schedules(self):
        group = "123456789@chatroom"
        legacy = f"wechatpadpro_group_{group}"
        target = f"wechatpadpro:GroupMessage:{group}"
        self.bot.enabled_groups = {group}
        self.bot.config["show_user_ranking"] = False
        async with self.manager.db.get_db.begin() as db:
            db.add(history.MessageHistory(
                session_id=legacy, sender_id="member", sender_name="WeChat member",
                message="wechat message", timestamp=int(time.time()), is_group=True,
            ))
        send = self.bot.context.send_message
        with tempfile.TemporaryDirectory() as tmp, patch.object(plugin.constant_module, "DATA_DIR", tmp):
            await self.bot.daily_generate_wordcloud()
        send.assert_awaited_once()
        self.assertEqual(send.await_args.args[0], target)
        send.reset_mock()
        with patch.object(plugin.asyncio, "sleep", new=AsyncMock()):
            await self.bot.auto_generate_wordcloud()
        send.assert_awaited_once()
        self.assertEqual(send.await_args.args[0], target)

    async def test_manual_commands_keep_history_after_instance_count_changes(self):
        first = "first:GroupMessage:10001"
        event = Mock(
            get_group_id=lambda: "10001", get_platform_name=lambda: "aiocqhttp",
            get_platform_id=lambda: "first", unified_msg_origin=first,
        )
        platforms = self.bot.context.platform_manager.platform_insts
        platforms.append(onebot("second"))
        self.assertEqual(self.manager.session_for_event(event), first)
        self.assertEqual(self.manager.history_sessions_for_event(first, event), [first])
        async with self.manager.db.get_db.begin() as db:
            db.add(history.MessageHistory(
                session_id="second:GroupMessage:10001", sender_id="other",
                sender_name="Other account", message="other history",
                timestamp=int(time.time()), is_group=True,
            ))
        platforms.pop()
        self.assertEqual(self.manager.session_for_event(event), first)
        with patch.object(plugin.Comp.Image, "fromFileSystem"):
            for cmd in (self.bot.generate_wordcloud_command, self.bot.today_command):
                replies = [reply async for reply in cmd(event)]
                self.assertEqual(len(replies), 1)
                self.assertIn("2条消息", event.chain_result.call_args.args[0][0].text)
                self.assertEqual(
                    self.bot.wordcloud_generator.process_texts.call_args.args[0],
                    ["first message", "second message"],
                )
                self.assertEqual(
                    self.bot.wordcloud_generator.generate_wordcloud.call_args.args[1], first
                )
        ranking = self.bot.context.send_message.await_args.args[1].chain[0].text
        self.assertIn("new name 贡献: 2 条", ranking)

    async def test_bad_platform_metadata_does_not_stop_explicit_delivery(self):
        bad = Mock(meta=Mock(side_effect=RuntimeError("metadata unavailable")))
        platforms = self.bot.context.platform_manager.platform_insts
        healthy = platforms[0]
        healthy.send_by_session = AsyncMock()
        platforms.insert(0, bad)
        self.bot.config["show_user_ranking"] = False
        target = "first:GroupMessage:10001"
        targets, _ = self.bot._scheduled_sessions([
            "aiocqhttp_group_10001", "first:GroupMessage:20002_10001",
            "we:GroupMessage:123456789@chatroom",
        ])
        self.assertEqual(
            targets,
            {target: ["first:GroupMessage:20002_10001"],
             "we:GroupMessage:123456789@chatroom": ["we:GroupMessage:123456789@chatroom"]},
        )
        with tempfile.TemporaryDirectory() as tmp, patch.object(plugin.constant_module, "DATA_DIR", tmp):
            await self.bot.daily_generate_wordcloud()
        with patch.object(plugin.asyncio, "sleep", new=AsyncMock()):
            await self.bot.auto_generate_wordcloud()
        self.bot.context.send_message.assert_not_awaited()
        self.assertEqual(
            [str(call.args[0]) for call in healthy.send_by_session.await_args_list],
            [target, target],
        )
        self.assertEqual(
            self.bot.wordcloud_generator.process_texts.call_args.args[0], ["second message"]
        )

    async def test_concurrent_daily_jobs_send_only_once(self):
        await self.assert_concurrent_daily_sends(elapsed=0)

    async def test_long_running_daily_job_keeps_its_lock(self):
        # 模拟仍在执行的任务超过旧锁的 30 分钟期限。
        await self.assert_concurrent_daily_sends(elapsed=1801)

    async def assert_concurrent_daily_sends(self, elapsed):
        self.bot.config["show_user_ranking"] = False
        ctx = multiprocessing.get_context("spawn")
        start = ctx.Barrier(2)
        ready = [ctx.Event(), ctx.Event()]
        counts = [ctx.Value("i", -1), ctx.Value("i", -1)]
        with tempfile.TemporaryDirectory() as tmp, patch.object(plugin.constant_module, "DATA_DIR", tmp):
            workers = [
                ctx.Process(
                    target=run_competing_daily_job,
                    args=(tmp, start, ready[i], ready[1 - i], counts[i], elapsed),
                )
                for i in range(2)
            ]
            try:
                for worker in workers:
                    worker.start()
                for worker in workers:
                    await asyncio.to_thread(worker.join, 60)
                    self.assertEqual(worker.exitcode, 0)
                self.assertEqual(sorted(count.value for count in counts), [0, 1])
            finally:
                for worker in workers:
                    if worker.is_alive():
                        worker.terminate()
                        worker.join()
                    worker.close()

            # 首次任务结束后，管理员仍能手动重新生成。
            await self.bot.daily_generate_wordcloud()
            self.bot.context.send_message.assert_awaited_once()

    def test_distinct_accounts_and_private_chats(self):
        self.bot.context.platform_manager.platform_insts.append(onebot("second"))
        keys = ["aiocqhttp_group_10001", "first:GroupMessage:10001", "second:GroupMessage:10001",
                "first:GroupMessage:20002_10001", "first:FriendMessage:10001"]
        targets, _ = self.bot._scheduled_sessions(keys)
        self.assertEqual(targets, {
            keys[1]: [keys[1], keys[3]], keys[2]: [keys[2]], keys[4]: [keys[4]],
        })
        event = Mock(get_group_id=lambda: "10001", get_platform_name=lambda: "aiocqhttp",
                     get_platform_id=lambda: "second")
        self.assertEqual(self.manager.session_for_event(event), keys[2])
