# DQRuleEvaluationError, SchemaValidationError, etc.

class MeterPlatformError(Exception):
    """Base exception for all meter platform errors."""


class ConfigLoadError(MeterPlatformError):
    """Raised when a config file is missing, empty, or malformed."""


class SchemaValidationError(MeterPlatformError):
    """Raised when a DataFrame does not match the expected schema."""


class DQRuleEvaluationError(MeterPlatformError):
    """Raised when a DQ rule fails to evaluate, e.g. column not found."""


class PipelineError(MeterPlatformError):
    """Raised when the pipeline fails at orchestration level."""