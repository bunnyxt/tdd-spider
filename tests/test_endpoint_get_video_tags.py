import unittest
from unittest import mock

from service import CodeError, FormatError, RateLimitError, Service, VideoTag, VideoTags
from service.endpoints import get_video_tags
from test_worker_selector import ScriptedSession, endpoints_for, response, worker


def valid_response():
    return {
        'code': 0,
        'message': '0',
        'ttl': 1,
        'data': [
            {'tag_id': 7, 'tag_name': 'tag'},
            {'tag_id': 11, 'tag_name': 'next'},
        ],
    }


class GetVideoTagsEndpointTest(unittest.TestCase):
    def test_fifth_attempt_uses_existing_backoff_and_records_recovery(self):
        url = 'https://tags.invalid/'
        service = Service(mode='worker', video_tag_attempts=5,
                          endpoints=endpoints_for('get_video_tags', [worker('tags', url)]))
        service._session = ScriptedSession({
            url: [response(412, b'blocked')] * 4 + [response(200, valid_response())]})

        with mock.patch('service.Service.random.random', return_value=0.5), \
                mock.patch('service.Service.time.sleep') as sleep:
            result = service.get_video_tags({'aid': 7})

        self.assertEqual(result.tags, [VideoTag(7, 'tag'), VideoTag(11, 'next')])
        self.assertEqual(sleep.call_args_list, [mock.call(i) for i in (1, 2, 3, 4)])
        self.assertEqual({row['name']: row['value'] for row in service.stats.totals()},
                         {'t1:http_412': 1, 't2:http_412': 1, 't3:http_412': 1,
                          't4:http_412': 1, 't5:ok': 1})

    def test_attempt_limit_is_scoped_to_tags_and_respects_explicit_retry(self):
        for endpoint, options, call_options, limit in (
                ('get_video_tags', {}, {}, 3),
                ('get_video_tags', {'video_tag_attempts': 5}, {}, 5),
                ('get_video_tags', {'video_tag_attempts': 5}, {'retry': 2}, 2),
                ('get_video_view', {'video_tag_attempts': 5}, {}, 3)):
            with self.subTest(endpoint=endpoint, limit=limit):
                url = 'https://worker.invalid/'
                service = Service(mode='worker', **options,
                                  endpoints=endpoints_for(endpoint, [worker('w', url)]))
                service._session = ScriptedSession({url: [response(412, b'blocked')] * limit})
                with mock.patch('service.Service.time.sleep'), self.assertRaises(RateLimitError):
                    getattr(service, endpoint)({'aid': 7}, **call_options)
                self.assertEqual(len(service._session.calls), limit)

    def test_adapts_a_valid_response_and_passes_request_options(self):
        request = mock.Mock(return_value=valid_response())

        result = get_video_tags.get(
            request, params={'aid': 7}, headers={'X-Test': 'yes'}, retry=2,
            timeout=3.0, colddown_factor=0.0)

        self.assertEqual(result, VideoTags([
            VideoTag(7, 'tag'), VideoTag(11, 'next')]))
        self.assertEqual(request.call_args.args, ('get_video_tags',))
        self.assertEqual(request.call_args.kwargs, {
            'params': {'aid': 7}, 'headers': {'X-Test': 'yes'}, 'retry': 2,
            'timeout': 3.0, 'colddown_factor': 0.0,
            'parser': get_video_tags.parse,
        })

    def test_parser_retries_invalid_json_and_configured_codes(self):
        self.assertIsNone(get_video_tags.parse('not json'))
        self.assertIsNone(get_video_tags.parse('{"code": -500}'))
        self.assertIsNone(get_video_tags.parse('{"code": -504}'))
        self.assertEqual(get_video_tags.parse('{"code": 0}'), {'code': 0})

    def test_nonzero_api_code_keeps_the_existing_business_error(self):
        response = valid_response()
        response['code'] = -404

        with self.assertRaises(CodeError) as raised:
            get_video_tags.get(lambda *args, **kwargs: response,
                               params={'aid': 7})

        self.assertEqual((raised.exception.endpoint, raised.exception.result_type,
                          raised.exception.code),
                         ('get_video_tags', VideoTags, -404))

    def test_invalid_shape_keeps_the_existing_format_error(self):
        response = valid_response()
        del response['data'][0]['tag_name']

        with self.assertRaises(FormatError) as raised:
            get_video_tags.get(lambda *args, **kwargs: response,
                               params={'aid': 7})

        self.assertEqual(raised.exception.endpoint, 'get_video_tags')
        self.assertIs(raised.exception.result_type, VideoTags)

    def test_service_public_method_delegates_to_the_adapter(self):
        service = Service(mode='direct', endpoints={})
        service._get = mock.Mock(return_value=valid_response())

        result = service.get_video_tags({'aid': 7})

        self.assertEqual(result, VideoTags([
            VideoTag(7, 'tag'), VideoTag(11, 'next')]))
        self.assertEqual(service._get.call_args.args, ('get_video_tags',))
        self.assertEqual(service._get.call_args.kwargs, {
            'params': {'aid': 7}, 'headers': None, 'retry': None,
            'timeout': None, 'colddown_factor': None,
            'parser': get_video_tags.parse,
        })


if __name__ == '__main__':
    unittest.main()
