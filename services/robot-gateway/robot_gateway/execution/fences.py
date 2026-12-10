"""Owned private execution values. Wire integers stay canonical decimal strings.

No object in this module grants authority merely by being constructed. Provider
validation and the durable store associate the values with a live binding.
"""
from dataclasses import dataclass
from typing import ClassVar
from open_robot_sdk import _native
from ..providers.nav_execution_wire import encode_message, parse_message


@dataclass(frozen=True, init=False)
class _WireValue:
    _wire: bytes
    kind: ClassVar[str]

    def __init__(self, value):
        if isinstance(value, type(self)):
            value = value.value
        object.__setattr__(self, '_wire', encode_message(self.kind, value))

    @property
    def value(self):
        return parse_message(self.kind, self._wire).value


class FenceRequest(_WireValue):
    kind = 'FenceRequest'


class FenceContext(_WireValue):
    kind = 'FenceContext'

    @property
    def request(self):
        return FenceRequest(self.value['ack']['request'])


class RearmAttempt(_WireValue):
    kind = 'RearmAttempt'


def public_receipt(context):
    receipt = context.value['ack']['receipt']
    receipt['control_epoch'] = int(receipt['control_epoch'])
    kind = 'TaskFenceReceipt' if context.request.value['kind'] == 'retire' else 'FenceReceipt'
    return _native.validate_model(kind, receipt)


@dataclass(frozen=True)
class VerifiedFence:
    context: FenceContext

    def __post_init__(self):
        object.__setattr__(self, 'context', FenceContext(self.context))
        public_receipt(self.context)

    @property
    def receipt(self):
        return public_receipt(self.context)


@dataclass(frozen=True, init=False)
class VerifiedStop:
    _wire: bytes

    def __init__(self, window):
        object.__setattr__(self, '_wire', encode_message('StopEnvelope', window))
        self.evidence  # Validate the public surface through the shared Rust model.

    @property
    def window(self):
        return parse_message('StopEnvelope', self._wire).value

    @property
    def context(self):
        return FenceContext(self.window['fence'])

    @property
    def evidence(self):
        value = self.window['evidence']
        value['control_epoch'] = int(value['control_epoch'])
        for name in ('sampled_at', 'confirmed_at'):
            for field in ('value_ns', 'uncertainty_ns'):
                value[name][field] = int(value[name][field])
        return _native.validate_model('StopEvidence', value)
