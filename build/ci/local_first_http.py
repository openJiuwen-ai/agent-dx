#!/usr/bin/env python3
"""Real API HTTPS/local Node RPC contract; backend supplied by the RPC fixture."""

import base64
import json
import logging
import os
import ssl
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

logging.basicConfig(level=logging.INFO, format='%(message)s', stream=sys.stdout)

endpoint = os.environ['ADX_TEST_API_ENDPOINT']
context = ssl.create_default_context(cafile=str(Path(os.environ['ADX_TEST_TLS_DIR']) / 'ca.pem'))


def call(method, path, body=None, request_id='probe', key='a' * 40):
    headers = {'X-Auth': key, 'Content-Type': 'application/json', 'X-Request-Id': request_id}
    request = urllib.request.Request(
        endpoint + path, method=method, headers=headers, data=None if body is None else json.dumps(body).encode()
    )
    try:
        with urllib.request.urlopen(request, context=context, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def create(name, request_id, **extra):
    return call(
        'POST',
        '/api/environment/v1/environments',
        {'name': name, 'namespace': 'lf', 'image': 'image', 'cpu': 100, 'memory': 1, **extra},
        request_id,
    )


def creation(result):
    status, value = result
    if not (status == 200):
        raise AssertionError(result)
    return json.loads(base64.b64decode(value['data']))


def identity(result):
    return creation(result)['environmentId']


for _ in range(100):
    try:
        if not (call('DELETE', '/api/environment/absent', key='wrong')[0] == 401):
            raise AssertionError()
        break
    except urllib.error.URLError:
        time.sleep(0.05)
else:
    raise AssertionError('API Server did not listen')
# Readiness requires both the Environment directory and the local-first node view.
for _ in range(100):
    if call('DELETE', '/api/environment/absent')[0] == 404:
        break
    time.sleep(0.05)
else:
    raise AssertionError('API Server directories did not synchronize')
# Rust additionally checks owners: Pack would select a twice, whereas local
# round-robin selects b.
time.sleep(1.1)
first = identity(create('first', 'first'))
second = identity(create('second', 'second'))
with ThreadPoolExecutor(max_workers=4) as executor:
    race = list(executor.map(lambda n: identity(create('race', 'race-' + str(n))), range(4)))
if not (set(race) == {'lf-race'}):
    raise AssertionError(race)
original = creation(create('race', 'another-client'))
if not (original['environmentId'] == 'lf-race'):
    raise AssertionError(original)
# A fresh request for a running name attaches to the original Env, preserving
# its creation identity. The Rust fixture also verifies its image stayed intact.
reused = creation(create('race', 'changed', image='other-image'))
if not (
    reused['environmentId'] == original['environmentId']
    and reused['requestId'] == original['requestId']
    and reused['newlyCreated'] is False
):
    raise AssertionError(reused)
if not (
    call(
        'POST',
        '/api/environment/v1/environments',
        {
            'name': 'race',
            'namespace': 'lf',
            'image': 'image',
            'cpu': 100,
            'memory': 1,
        },
        'other-tenant',
        key='b' * 40,
    )[0]
    == 409
):
    raise AssertionError()
# The Rust fixture checks authoritative owners before deleting these executions;
# deletion retires the records that its round-robin assertions need to inspect.
logging.info(
    'PASS HTTPS local-first: round-robin, four concurrent creates, '
    'same-ID replay, unchanged name reuse, tenant conflict'
)
