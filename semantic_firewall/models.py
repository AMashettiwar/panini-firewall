from pydantic import BaseModel, ConfigDict
from typing import Callable

class RuleDefinition(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)
    
    id: str
    priority: int
    condition_lambda: Callable[[str, str], bool]
    transform_lambda: Callable[[str], str]

class FirewallViolation(Exception):
    """Raised when a rule dictates a hard block instead of a transform."""
    pass
