// Le schéma rediss:// est ignoré ailleurs : sans CA, le client se replierait en clair.
export function assertRedisCa(redisUrl: string, ca: string | undefined): void {
  if (redisUrl.toLowerCase().startsWith("rediss://") && !ca) {
    throw new Error("APP_REDIS_URL uses rediss:// but APP_REDIS_CA or APP_REDIS_CA_PATH is not set");
  }
}
