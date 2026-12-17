export interface ConnectionInterface<T = unknown> {
  up(): Promise<void>;
  down(): Promise<void>;
  getClient(): T;
}
