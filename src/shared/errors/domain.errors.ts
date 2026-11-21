export abstract class DomainError extends Error {
  public abstract readonly code: string;

  protected constructor(message: string) {
    super(message);
    this.name = new.target.name;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

export class InvalidUserIdError extends DomainError {
  public readonly code = 'INVALID_USER_ID';

  public constructor(reason = 'User ID must be a non-empty valid identifier') {
    super(reason);
  }
}

export class InvalidConnectionIdError extends DomainError {
  public readonly code = 'INVALID_CONNECTION_ID';

  public constructor(reason = 'Connection ID must be a non-empty string') {
    super(reason);
  }
}

export class SimulatedIdentityDisabledError extends DomainError {
  public readonly code = 'SIMULATED_IDENTITY_DISABLED';

  public constructor(
    reason = 'Simulated authentication is disabled in this environment',
  ) {
    super(reason);
  }
}
