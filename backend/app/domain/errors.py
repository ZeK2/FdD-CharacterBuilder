class DomainError(Exception):
    """Base class for domain error"""

class UserAlreadyExistsError(DomainError):
    pass

class AuthentificationError(DomainError):
    pass