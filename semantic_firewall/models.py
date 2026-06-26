from pydantic import BaseModel, ConfigDict, Field
from typing import Callable
import uuid

class RuleDefinition(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)
    
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    priority: int = Field(..., ge=1, description="1=General (Utsarga), >=2=Exception (Apavāda)")
    condition_lambda: Callable[[str, str], bool]
    transform_lambda: Callable[[str], str]

class FirewallViolation(Exception):
    """Raised when a rule dictates a hard block instead of a transform."""
    pass
