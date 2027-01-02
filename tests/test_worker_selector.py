import inspect
import json
import logging
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from unittest import TestCase, mock

import requests

from service import (ResponseError, Service, RateLimitError,
                     WorkerConfigurationError,
                     WorkerSelector, default_rate_limit, member_card_rate_limit)


def worker(worker_id, url, platform='test', weight=1, enabled=True):
    return {
        'id': worker_id,
        'url': url,
        'platform': platform,
        'weight': weight,
        'enabled': enabled,
    }


def endpoints_for(endpoint, workers):
    return {endpoint: {'direct': 'https://direct.invalid/', 'workers': workers}}


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def response(status, body):
    item = requests.Response()
    item.status_code = status
    item.headers = {}
    item._content = (body if isinstance(body, bytes)
                     else json.dumps(body).encode())
    item._content_consumed = True
    item.url = 'https://worker.invalid/'
    return item


class ScriptedSession:
    def __init__(self, responses_by_url):
        self.responses_by_url = {
            url: list(responses) for url, responses in responses_by_url.items()
        }
        self.calls = []
        self.agents = []

    def get(self, url, **kwargs):
        self.calls.append(url)
        self.agents.append(kwargs.get('headers', {}).get('User-Agent'))
        return self.responses_by_url[url].pop(0)


class WorkerSelectorConfigTest(TestCase):
    def test_weight_repeats_a_worker_and_disabled_ones_are_left_out(self):
        selector = WorkerSelector(endpoints_for('view', [
            worker('one', 'https://one.invalid/'),
            worker('new', 'https://new.invalid/', weight=2),
            worker('off', 'https://off.invalid/', enabled=False),
        ]))

        with mock.patch('service.worker.random.choice',
                        side_effect=lambda items: items[0]) as choose:
            selector.select('view')
        available = choose.call_args.args[0]
        self.assertEqual([item.id for item in available].count('new'), 2)
        self.assertEqual([item.id for item in available].count('one'), 1)
        self.assertNotIn('off', {item.id for item in available})

    def test_a_bare_url_string_is_rejected(self):
        # the only accepted worker entry is a full object; a bare URL used to
        # be accepted and silently invented an id, platform, weight and enabled
        with self.assertRaises(WorkerConfigurationError):
            WorkerSelector(endpoints_for('view', ['https://worker.invalid/']))

    def test_invalid_new_worker_fields_are_rejected(self):
        invalid = [
            worker('', 'https://worker.invalid/'),
            worker('w', ''),
            worker('w', 'https://worker.invalid/', platform=''),
            worker('w', 'https://worker.invalid/', weight=0),
            worker('w', 'https://worker.invalid/', weight=True),
            worker('w', 'https://worker.invalid/', enabled='yes'),
        ]
        for item in invalid:
            with self.subTest(item=item), self.assertRaises(ValueError):
                WorkerSelector(endpoints_for('view', [item]))

    def test_every_worker_field_is_required(self):
        # no defaults: a config that does not say is a config that is wrong
        complete = worker('a', 'https://a.invalid/')
        for field in ('id', 'url', 'platform', 'weight', 'enabled'):
            partial = {k: v for k, v in complete.items() if k != field}
            with self.assertRaises(WorkerConfigurationError) as raised:
                WorkerSelector(endpoints_for('view', [partial]))
            self.assertIn(field, str(raised.exception))

    def test_enabled_false_is_honoured_and_not_mistaken_for_missing(self):
        selector = WorkerSelector(endpoints_for('view', [
            worker('on', 'https://on.invalid/'),
            worker('off', 'https://off.invalid/', enabled=False),
        ]))
        with mock.patch('service.worker.random.choice',
                        side_effect=lambda items: items[0]) as choose:
            selector.select('view')
        self.assertEqual({item.id for item in choose.call_args.args[0]}, {'on'})

    def test_unknown_new_worker_field_is_rejected(self):
        item = worker('w', 'https://worker.invalid/')
        item['enable'] = False
        with self.assertRaisesRegex(ValueError, 'Unknown worker field'):
            WorkerSelector(endpoints_for('view', [item]))

    def test_worker_ids_only_need_to_be_unique_within_an_endpoint(self):
        endpoints = {
            'view': {'workers': [worker('same', 'https://one.invalid/')]},
            'card': {'workers': [worker('same', 'https://two.invalid/')]},
        }
        WorkerSelector(endpoints)

        endpoints['view']['workers'].append(
            worker('same', 'https://three.invalid/'))
        with self.assertRaisesRegex(ValueError, 'Duplicate worker id'):
            WorkerSelector(endpoints)

    def test_service_exits_on_invalid_worker_configuration(self):
        endpoints = endpoints_for('view', [
            worker('same', 'https://one.invalid/'),
            worker('same', 'https://two.invalid/'),
        ])
        with self.assertRaises(SystemExit):
            Service(mode='worker', endpoints=endpoints)

    def test_service_exits_on_invalid_request_mode(self):
        with self.assertRaises(SystemExit):
            Service(mode='invalid', endpoints={})

    def test_worker_configuration_is_validated_at_construction(self):
        endpoints = {
            'unused': {'workers': []},
            'view': {'workers': [worker('view-a', 'https://a.invalid/')]},
        }
        with self.assertRaises(SystemExit):
            Service(mode='worker', endpoints=endpoints)

    def test_direct_mode_does_not_validate_or_create_a_worker_selector(self):
        endpoints = {
            'view': {
                'direct': 'https://direct.invalid/',
                'workers': [{'not': 'a valid worker'}],
            },
        }
        service = Service(mode='direct', endpoints=endpoints)
        self.assertIsNone(service._worker_selector)
        service._session = ScriptedSession({
            'https://direct.invalid/': [response(200, {'code': 0})],
        })
        self.assertEqual(service._get('view'), {'code': 0})

    def test_request_methods_cannot_override_an_instances_mode(self):
        methods = [Service._get, Service.get_video_view_profile,
                   Service.get_video_view_stats, Service.get_video_view_raw, Service.get_video_tags,
                   Service.get_member_card, Service.get_member_relation]
        for method in methods:
            self.assertNotIn('mode', inspect.signature(method).parameters)

    def test_corrupted_private_mode_still_fails_explicitly(self):
        service = Service(mode='direct', endpoints={})
        service._mode = 'invalid'
        with self.assertRaises(SystemExit):
            service._get('view')


class WorkerSelectorSelectionTest(TestCase):
    def setUp(self):
        self.selector = WorkerSelector({
            'view': {'workers': [
                worker('view-a', 'https://a.invalid/', weight=1),
                worker('view-b', 'https://b.invalid/', weight=2),
                worker('view-c', 'https://c.invalid/', weight=3),
                worker('view-off', 'https://off.invalid/', enabled=False),
            ]},
            'card': {'workers': [
                worker('card-a', 'https://card.invalid/'),
            ]},
        })

    def test_weighted_selection_follows_the_configured_ratio(self):
        picked = Counter()
        with mock.patch('service.worker.random.choice',
                        side_effect=lambda items: items[0]) as choose:
            self.selector.select('view')
        pool = choose.call_args.args[0]
        for item in pool:
            picked[item.id] += 1
        self.assertEqual(picked, Counter({'view-c': 3, 'view-b': 2, 'view-a': 1}))

    def test_disabled_workers_are_never_selected(self):
        with mock.patch('service.worker.random.choice',
                        side_effect=lambda items: items[0]) as choose:
            self.selector.select('view')
        self.assertNotIn('view-off',
                         {item.id for item in choose.call_args.args[0]})

    def test_empty_pool_is_reported(self):
        with self.assertRaises(WorkerConfigurationError):
            WorkerSelector({'view': {'workers': []}})

    def test_a_rate_limit_never_takes_a_worker_out_of_the_pool(self):
        # the selector is stateless: nothing a response says can shrink the
        # candidate set, so a limited worker keeps taking its share of traffic
        seen = {self.selector.select('view').id for _ in range(300)}
        self.assertEqual(seen, {'view-a', 'view-b', 'view-c'})

    def test_300_threads_select_safely(self):
        with ThreadPoolExecutor(max_workers=300) as pool:
            selected = list(pool.map(lambda _: self.selector.select('card'),
                                     range(3000)))
        self.assertEqual({item.id for item in selected}, {'card-a'})


class RateLimitCheckerTest(TestCase):
    def test_default_checker_only_handles_http_412(self):
        limited = default_rate_limit(response(412, b'blocked'))
        self.assertEqual(limited.reason, 'http_412')
        self.assertIsNone(default_rate_limit(response(200, {'code': -412})))
        self.assertIsNone(default_rate_limit(response(200, {'code': -352})))

    def test_member_card_extends_default_with_json_352(self):
        limited = member_card_rate_limit(response(200, {'code': -352}))
        self.assertEqual(limited.reason, 'code_-352')
        self.assertEqual(member_card_rate_limit(response(412, b'blocked')).reason,
                         'http_412')
        self.assertIsNone(member_card_rate_limit(response(200, {'code': -404})))
        self.assertIsNone(member_card_rate_limit(response(500, {'code': -352})))
        self.assertIsNone(member_card_rate_limit(response(200, b'not json')))


class ServiceWorkerRoutingTest(TestCase):
    def make_service(self, endpoint, workers, responses, **kwargs):
        service = Service(
            mode='worker', colddown_factor=0,
            endpoints=endpoints_for(endpoint, workers), **kwargs)
        service._session = ScriptedSession(responses)
        return service

    def test_412_that_recovers_on_retry_is_not_an_error_at_all(self):
        # 7.75% of video-view requests come back 412 and 99% of those succeed
        # on the next attempt; treating one as fatal on sight would throw the
        # recoverable majority away
        service = self.make_service('view', [
            worker('only', 'https://only.invalid/'),
        ], {'https://only.invalid/': [
            response(412, b'blocked'),
            response(200, {'code': 0}),
        ]})

        with mock.patch('service.Service.time.sleep'):
            self.assertEqual(service._get('view'), {'code': 0})

        self.assertEqual(len(service._session.calls), 2)

    def test_every_trial_rate_limited_raises_RateLimitError(self):
        service = self.make_service('view', [
            worker('only', 'https://only.invalid/'),
        ], {'https://only.invalid/': [response(412, b'blocked')] * 3})

        with mock.patch('service.Service.time.sleep'):
            with self.assertRaises(RateLimitError) as raised:
                service._get('view', retry=3)

        self.assertEqual(raised.exception.reason, 'http_412')
        self.assertEqual(len(service._session.calls), 3)

    def test_a_mix_of_failures_is_an_ordinary_exhausted_request(self):
        # only a run of nothing but rate limits means "wall"; one timeout or
        # 502 in the mix makes it bad luck, and the caller should not back off
        # as though it were being throttled
        service = self.make_service('view', [
            worker('only', 'https://only.invalid/'),
        ], {'https://only.invalid/': [
            response(412, b'blocked'),
            response(503, b'unavailable'),
            response(412, b'blocked'),
        ]})

        with mock.patch('service.Service.time.sleep'):
            with self.assertRaises(ResponseError) as raised:
                service._get('view', retry=3)

        self.assertEqual(raised.exception.reason, 'http_412')
        self.assertEqual(raised.exception.trials, 3)

    def test_a_rate_limited_worker_keeps_taking_its_share_of_retries(self):
        service = self.make_service('view', [
            worker('a', 'https://a.invalid/'),
            worker('b', 'https://b.invalid/'),
        ], {
            'https://a.invalid/': [response(412, b'blocked')] * 3,
            'https://b.invalid/': [response(412, b'blocked')] * 3,
        })

        with mock.patch('service.Service.time.sleep'), \
                mock.patch('service.worker.random.choice',
                           side_effect=lambda items: items[0]) as choose:
            with self.assertRaises(RateLimitError):
                service._get('view', retry=3)

        # nothing a response says takes a worker out of the candidate set
        self.assertEqual({item.id for item in choose.call_args.args[0]},
                         {'a', 'b'})

    def test_in_body_352_is_never_returned_as_a_response(self):
        # status is 200 and the body is valid JSON, so without the rate-limit
        # check this would be handed back to the caller as data
        service = self.make_service('get_member_card', [
            worker('only', 'https://only.invalid/'),
        ], {'https://only.invalid/': [response(200, {'code': -352})] * 3})

        with mock.patch('service.Service.time.sleep'):
            with self.assertRaises(RateLimitError) as raised:
                service._get('get_member_card', retry=3)

        self.assertEqual(raised.exception.reason, 'code_-352')

    def test_in_body_352_still_retries_and_can_recover(self):
        service = self.make_service('get_member_card', [
            worker('only', 'https://only.invalid/'),
        ], {'https://only.invalid/': [
            response(200, {'code': -352}),
            response(200, {'code': 0}),
        ]})

        with mock.patch('service.Service.time.sleep'):
            self.assertEqual(service._get('get_member_card'),
                             {'code': 0})

    @mock.patch('service.worker.random.choice', side_effect=lambda items: items[0])
    def test_json_352_uses_member_card_checker_without_60_second_sleep(self, _choice):
        service = self.make_service('get_member_card', [
            worker('a', 'https://a.invalid/'),
            worker('b', 'https://b.invalid/'),
        ], {
            'https://a.invalid/': [response(200, {'code': -352}),
                                   response(200, {'code': 0})],
            'https://b.invalid/': [response(200, {'code': 0})],
        })

        with mock.patch('service.Service.time.sleep') as sleep:
            result = service._get('get_member_card')

        self.assertEqual(result, {'code': 0})
        self.assertNotIn(mock.call(60), sleep.mock_calls)

    def test_member_card_uses_generic_json_parser_and_retries_non_json(self):
        service = self.make_service('get_member_card', [
            worker('a', 'https://a.invalid/'),
        ], {'https://a.invalid/': [
            response(200, b'not json'),
            response(200, {'code': 0}),
        ]})

        with mock.patch('service.Service.time.sleep'):
            result = service._get('get_member_card')

        self.assertEqual(result, {'code': 0})
        self.assertEqual(service._session.calls,
                         ['https://a.invalid/', 'https://a.invalid/'])

    @mock.patch('service.worker.random.choice', side_effect=lambda items: items[0])
    def test_member_card_can_recover_on_the_fifth_attempt_by_default(self, _choice):
        valid = {
            'code': 0, 'message': '0', 'ttl': 1,
            'data': {'card': {
                'mid': '123', 'name': 'name', 'sex': '保密',
                'face': 'https://image.invalid/', 'sign': '',
            }},
        }
        service = self.make_service('get_member_card', [
            worker('a', 'https://a.invalid/'),
            worker('b', 'https://b.invalid/'),
        ], {
            'https://a.invalid/': [response(200, {'code': -352})] * 4 + [response(200, valid)],
            'https://b.invalid/': [response(200, valid)],
        })

        with mock.patch('service.Service.time.sleep'):
            card = service.get_member_card({'mid': 123})

        self.assertEqual((card.mid, card.name), ('123', 'name'))
        self.assertEqual(len(service._session.calls), 5)
        self.assertEqual(service.get_default_retry('get_member_card'), 5)

    def test_video_tags_can_recover_on_the_fifth_attempt_by_default(self):
        url = 'https://only.invalid/'
        valid = {'code': 0, 'message': 'ok', 'ttl': 1, 'data': []}
        service = self.make_service('get_video_tags', [worker('only', url)], {
            url: [response(200, {'code': -504})] * 4 + [response(200, valid)],
        })
        with mock.patch('service.Service.time.sleep'):
            self.assertEqual(service.get_video_tags({'aid': 7}).tags, [])
        self.assertEqual(len(service._session.calls), 5)

    def test_endpoint_attempt_limits_and_overrides(self):
        url = 'https://only.invalid/'
        for endpoint, method, params, default in [
            ('get_member_card', 'get_member_card', {'mid': 7}, 5),
            ('get_video_tags', 'get_video_tags', {'aid': 7}, 5),
            ('get_video_view_profile', 'get_video_view_profile', {'aid': 7}, 3),
        ]:
            for config, request, expected in [
                ({}, {}, default),
                ({'retry': 3}, {}, 3),
                ({}, {'retry': 2}, 2),
                ({'retry': 2}, {'retry': 1}, 1),
            ]:
                with self.subTest(endpoint=endpoint, config=config, request=request):
                    service = self.make_service(endpoint, [worker('only', url)],
                                                {url: [response(503, b'unavailable')] * 6}, **config)
                    self.assertEqual(service.get_default_retry(), config.get('retry', 3))
                    self.assertEqual(service.get_default_retry(endpoint), config.get('retry', default))
                    with mock.patch('service.Service.time.sleep'), self.assertRaises(ResponseError) as raised:
                        getattr(service, method)(params, **request)
                    self.assertEqual(raised.exception.trials, expected)
                    self.assertEqual(len(service._session.calls), expected)

    def test_ordinary_failure_can_retry_the_same_worker(self):
        service = self.make_service('view', [
            worker('a', 'https://a.invalid/'),
        ], {'https://a.invalid/': [
            response(500, b'upstream failed'),
            response(200, {'code': 0}),
        ]})

        with mock.patch('service.Service.time.sleep'):
            result = service._get('view')

        self.assertEqual(result, {'code': 0})
        self.assertEqual(service._session.calls,
                         ['https://a.invalid/', 'https://a.invalid/'])

    def test_exhaustion_reports_the_last_failure_and_the_trial_count(self):
        # without this the caller only learns "it failed", and answering what
        # actually failed means re-running the job with debug logging on
        service = self.make_service('view', [
            worker('only', 'https://only.invalid/'),
        ], {'https://only.invalid/': [response(503, b'unavailable')] * 3})

        with mock.patch('service.Service.time.sleep'):
            with self.assertRaises(ResponseError) as raised:
                service._get('view', retry=3)

        self.assertEqual(raised.exception.reason, 'http_503')
        self.assertEqual(raised.exception.trials, 3)
        self.assertEqual(raised.exception.endpoint, 'view')

    def test_exhaustion_reason_tracks_the_last_failure_not_the_first(self):
        service = self.make_service('view', [
            worker('only', 'https://only.invalid/'),
        ], {'https://only.invalid/': [
            response(502, b'bad gateway'),
            response(200, b'not json'),
        ]})

        with mock.patch('service.Service.time.sleep'):
            with self.assertRaises(ResponseError) as raised:
                service._get('view', retry=2)

        self.assertEqual(raised.exception.reason, 'json_error')

    def test_direct_rate_limit_does_not_use_selector(self):
        service = Service(mode='direct', endpoints=endpoints_for('view', []))
        service._session = ScriptedSession({
            'https://direct.invalid/': [response(412, b'blocked')] * 2,
        })
        with mock.patch('service.Service.time.sleep'):
            with self.assertRaises(RateLimitError) as raised:
                service._get('view', retry=2)
        self.assertEqual(raised.exception.reason, 'http_412')
        self.assertIsNone(service._worker_selector)
