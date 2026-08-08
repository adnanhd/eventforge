"""Annotation markers for eventforge wiring, validation, and serialization.

Used with ``typing.Annotated`` to declare topic bindings, payload
constraints, and serialization policies on function signatures::

    def forward(
        batch: Annotated[Tensor, Topic("batch_start"), Shape(-1, 3, -1, -1)],
        model: Annotated[nn.Module, Topic("model"), Serialization("checksum")],
    ): ...

Markers are pure metadata -- they carry no runtime logic themselves.
The eventforge dispatcher reads them at wire-time to:

  * bind parameters to topics (``Topic``)
  * attach validators to those topics (``Shape``, ``Dtype``, ``Device``)
  * choose serialization strategy for telemetry (``Serialization``)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Sequence, Tuple, Union


@dataclass(frozen=True)
class Topic:
    """Bind a parameter to a named event topic."""
    name: str


@dataclass(frozen=True)
class Shape:
    """Validate tensor shape. -1 means any size on that dimension."""
    dims: Tuple[int, ...]

    def __init__(self, *dims: int) -> None:
        object.__setattr__(self, "dims", dims)

    def validate(self, tensor: Any) -> None:
        if not hasattr(tensor, "shape"):
            raise TypeError(f"expected tensor with shape, got {type(tensor)}")
        actual = tuple(tensor.shape)
        if len(actual) != len(self.dims):
            raise ValueError(
                f"expected {len(self.dims)}D tensor, got {len(actual)}D"
            )
        for i, (expected, got) in enumerate(zip(self.dims, actual)):
            if expected != -1 and expected != got:
                raise ValueError(
                    f"dim {i}: expected {expected}, got {got}"
                )


@dataclass(frozen=True)
class Dtype:
    """Validate tensor dtype."""
    dtype: str

    def validate(self, tensor: Any) -> None:
        actual = str(tensor.dtype)
        if self.dtype not in actual:
            raise ValueError(f"expected dtype {self.dtype}, got {actual}")


@dataclass(frozen=True)
class Device:
    """Validate tensor device."""
    device: str

    def validate(self, tensor: Any) -> None:
        actual = str(tensor.device)
        if self.device not in actual:
            raise ValueError(f"expected device {self.device}, got {actual}")


@dataclass(frozen=True)
class SameDeviceAs:
    """Validate that tensor is on the same device as a named topic's value."""
    topic: str


@dataclass(frozen=True)
class Serialization:
    """Declare how to serialize this parameter for telemetry.

    Strategies:
      - "full": model_dump() the entire value (default for BaseModel)
      - "checksum": hash the value (for nn.Module, large tensors)
      - "shape_only": record only tensor shape/dtype/device
      - "stats": record mean/std/min/max
      - "skip": never serialize
    """
    strategy: str = "full"
