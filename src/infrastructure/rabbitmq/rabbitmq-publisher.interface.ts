export const RABBITMQ_PUBLISHER = Symbol('RABBITMQ_PUBLISHER');

export interface PublishMessageInput {
  readonly exchange: string;
  readonly routingKey: string;
  readonly messageId: string;
  readonly payload: Record<string, unknown>;
  readonly occurredAt: Date;
}

export interface RabbitMqPublisherPort {
  publish(input: PublishMessageInput): Promise<void>;
  isConnected(): boolean;
  onReconnected(listener: () => void): () => void;
}
