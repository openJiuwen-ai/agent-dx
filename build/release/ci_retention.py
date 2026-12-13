#!/usr/bin/env python3
"""Preview or configure OBS expiration for temporary CI transfers only."""

import argparse
import json
import os

from obs_upload import DEFAULT_BUCKET, DEFAULT_ENDPOINT, configured_obs_client, stdout_logger

PREFIX = 'adx/ci/'
RULE_ID = 'adx-ci-temporary-artifacts'
DAYS = 3


def plain_value(value):
    """Detach SDK dict/list models without invoking their pickle hooks."""
    if isinstance(value, dict):
        return {key: plain_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [plain_value(item) for item in value]
    return value


def plan(current_rules, days=DAYS):
    if not isinstance(days, int) or not 1 <= days <= DAYS:
        raise ValueError(f'retention days must be between 1 and {DAYS}')
    rules = []
    for rule in current_rules:
        if rule.get('id') == RULE_ID:
            if rule.get('prefix') != PREFIX:
                raise ValueError('CI retention rule ID is already used for another prefix')
        else:
            rules.append(plain_value(rule))
    rules.append({'id': RULE_ID, 'prefix': PREFIX, 'status': 'Enabled', 'expiration': {'days': days}})
    return rules


def read_rules(client, bucket):
    response = client.getBucketLifecycle(bucket)
    if response.status == 404 and response.errorCode == 'NoSuchLifecycleConfiguration':
        return []
    if response.status >= 300:
        raise RuntimeError(f'cannot read OBS CI retention: status={response.status}')
    configuration = response.body.get('lifecycleConfig')
    if configuration is None:
        raise RuntimeError('OBS lifecycle response is missing lifecycleConfig')
    rules = plain_value(configuration.get('rule') or [])
    for rule in rules:
        for field in ('transition', 'noncurrentVersionTransition'):
            if rule.get(field) == []:
                rule.pop(field)
    return rules


def require_rule(rules):
    for rule in rules:
        if rule.get('prefix') != PREFIX or rule.get('status') != 'Enabled':
            continue
        days = (rule.get('expiration') or {}).get('days')
        if isinstance(days, int) and 1 <= days <= DAYS:
            return
    raise RuntimeError(f'OBS CI retention must expire {PREFIX} within {DAYS} days; run ci_retention.py --apply')


def configure(client, bucket, days=DAYS, apply=False):
    versioning = client.getBucketVersioning(bucket)
    if versioning.status >= 300:
        raise RuntimeError(f'cannot read OBS versioning: status={versioning.status}')
    if versioning.body == 'Enabled':
        raise RuntimeError('CI retention requires disabled or suspended bucket versioning')
    rules = plan(read_rules(client, bucket), days)
    if apply:
        response = client.setBucketLifecycle(bucket, {'rule': rules})
        if response.status >= 300:
            raise RuntimeError(f'cannot configure OBS CI retention: status={response.status}')
        if read_rules(client, bucket) != rules:
            raise RuntimeError('OBS CI retention readback differs from the requested rules')
    return {'bucket': bucket, 'applied': apply, 'rules': rules}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true', help='write and read back the proposed lifecycle rules')
    parser.add_argument('--days', type=int, default=DAYS)
    args = parser.parse_args()
    client = configured_obs_client(os.getenv('ADX_OBS_ENDPOINT', DEFAULT_ENDPOINT))
    try:
        result = configure(client, os.getenv('ADX_OBS_BUCKET', DEFAULT_BUCKET), args.days, args.apply)
        stdout_logger().info(json.dumps(result, indent=2))
    finally:
        client.close()


if __name__ == '__main__':
    main()
