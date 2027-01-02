"""The same upstream detail can serve three different consumers."""
import json
from pathlib import Path
import unittest
from unittest import mock

from service import CodeError, RateLimitError, ResponseError, Service, VideoViewProfile, VideoViewStats
from task.task import prepare_video, update_video
from test_endpoint_get_video_view_profile import expected_result
from test_worker_selector import ScriptedSession, response, worker


UPSTREAM = 'https://api.bilibili.com/x/web-interface/view'
PROFILE = 'https://profile.invalid/'
STATS = 'https://stats.invalid/'
BODY = (Path(__file__).parent / 'fixtures' / 'video_view.json').read_bytes()


def make_service(mode, replies, direct=UPSTREAM):
    service = Service(mode=mode, endpoints={
        'get_video_view_profile': {'direct': direct, 'workers': [worker('profile', PROFILE)]},
        'get_video_view_stats': {'workers': [worker('stats', STATS)]},
    })
    service._session = ScriptedSession(replies)
    return service


class VideoViewContractsTest(unittest.TestCase):
    def test_example_routes_use_the_new_keys_during_a_rolling_upgrade(self):
        example = Path(__file__).parents[1] / 'service' / 'endpoints.json.example'
        config = json.loads(example.read_text())
        for old, new, url in [('get_video_view', 'get_video_view_profile', PROFILE),
                              ('get_video_view_trimmed', 'get_video_view_stats', STATS)]:
            self.assertNotIn(old, config)
            config[new]['workers'] = [worker(new, url)]
            config[old] = {'workers': [worker(old, 'https://old.invalid/')]}
        service = Service(mode='worker', endpoints=config)
        service._session = ScriptedSession({PROFILE: [response(200, BODY)], STATS: [response(200, BODY)]})
        self.assertEqual(service.get_video_view_profile({'aid': 7}).aid, 7)
        self.assertEqual(service.get_video_view_stats({'aid': 7}).aid, 7)
        self.assertEqual(service._session.calls, [PROFILE, STATS])

    def test_same_collection_and_parts_across_transports(self):
        direct = make_service('direct', {UPSTREAM: [response(200, BODY), response(200, BODY)]})
        raw = direct.get_video_view_raw({'aid': 7})
        self.assertEqual(raw, BODY)
        profile = json.loads(raw)
        data = profile['data']
        self.assertEqual(len(data.pop('pages')), 2)
        self.assertIn('sections', data.pop('ugc_season'))
        stats = dict(profile, data={key: data[key] for key in ('aid', 'bvid', 'stat')})
        remote = make_service('worker', {PROFILE: [response(200, profile)], STATS: [response(200, stats)]})

        expected = expected_result()._replace(videos=2)
        for service in (direct, remote):
            result = service.get_video_view_profile({'aid': 7})
            self.assertIsInstance(result, VideoViewProfile)
            self.assertEqual(result, expected)
            self.assertTrue({'pages', 'ugc_season', 'extra'}.isdisjoint(result._fields))
        counters = remote.get_video_view_stats({'aid': 7})
        self.assertIsInstance(counters, VideoViewStats)
        self.assertEqual(counters, VideoViewStats('BV1', 7, expected.stat))
        self.assertEqual(direct._session.calls, [UPSTREAM, UPSTREAM])
        self.assertEqual(remote._session.calls, [PROFILE, STATS])

    def test_creation_and_refresh_reuse_profile_without_a_second_statistics_fetch(self):
        payload = json.loads(BODY)
        del payload['data']['pages'], payload['data']['ugc_season']
        service = make_service('worker', {PROFILE: [response(200, payload), response(200, payload)]})
        with mock.patch('task.task._get_video_tags_str', return_value=''), \
                mock.patch('task.task.query_member_via_mid'), \
                mock.patch('task.task.update_video_profile', return_value=[]) as persist:
            created = prepare_video(7, service, test_exist=False)
            update_video(7, service)
        expected = expected_result()._replace(videos=2)
        self.assertEqual((created.video.videos, created.video.mid, created.staff), (2, 8, expected.staff))
        self.assertEqual((created.record.view, created.record.like), (1, 7))
        self.assertEqual(persist.call_args.args[:3], (7, expected, None))
        self.assertEqual(service._session.calls, [PROFILE, PROFILE])

    def test_raw_rejects_worker_mode_and_misconfigured_direct_before_request(self):
        for service in (make_service('worker', {}), make_service('direct', {}, direct=PROFILE)):
            with self.assertRaises(ValueError):
                service.get_video_view_raw({'aid': 7})
            self.assertEqual(service._session.calls, [])

    def test_raw_preserves_api_error_bytes_while_typed_methods_raise(self):
        body = b'{ "code": -404, "message": "gone", "ttl": 1 }\n'
        direct = make_service('direct', {UPSTREAM: [response(200, body)]})
        self.assertEqual(direct.get_video_view_raw({'aid': 7}), body)
        remote = make_service('worker', {PROFILE: [response(200, body)], STATS: [response(200, body)]})
        for method, endpoint in [(remote.get_video_view_profile, 'get_video_view_profile'),
                                 (remote.get_video_view_stats, 'get_video_view_stats')]:
            with self.assertRaises(CodeError) as error:
                method({'aid': 7})
            self.assertEqual((error.exception.endpoint, error.exception.code), (endpoint, -404))

    def test_raw_shares_retry_json_and_rate_limit_checks(self):
        service = make_service('direct', {UPSTREAM: [
            response(503, b'busy'), response(200, BODY), response(200, b'bad'), response(412, b''),
        ]})
        with mock.patch('service.Service.time.sleep'):
            self.assertEqual(service.get_video_view_raw({'aid': 7}, retry=2), BODY)
        with self.assertRaises(ResponseError) as error:
            service.get_video_view_raw({'aid': 7}, retry=1)
        self.assertEqual(error.exception.reason, 'json_error')
        with self.assertRaises(RateLimitError):
            service.get_video_view_raw({'aid': 7}, retry=1)
        self.assertEqual(service._session.calls, [UPSTREAM] * 4)
