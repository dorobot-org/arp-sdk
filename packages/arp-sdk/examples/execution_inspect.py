"""Read-only 0.2 client example; endpoint and bearer are supplied explicitly.

SDK_ENDPOINT=ws://127.0.0.1:9000/execution/v1 SDK_TOKEN=... python execution_inspect.py
Use a credential with execution.read. This example does not claim control.
"""
import json
import os
from open_robot_sdk import Client
from open_robot_sdk.errors import SdkError
from open_robot_sdk.transports import WsTransport


def main():
    client = Client(transport=WsTransport(os.environ['SDK_ENDPOINT'], os.environ['SDK_TOKEN']))
    try:
        for definition in client.discover():
            print(json.dumps(definition))
            print(json.dumps(client.read_state(definition['robot_id'])))
    except SdkError as error:
        print(f'{error.code}: {error.detail}')
        raise
    finally:
        client.close()


if __name__ == '__main__':
    main()
