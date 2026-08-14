// db/index.ts 创建可选的托管 D1/Drizzle 数据库适配器。
import { env } from "cloudflare:workers";
import { drizzle } from "drizzle-orm/d1";
import * as schema from "./schema";

/** 在托管 Worker 上创建 Drizzle/D1 客户端；指挥台主数据仍走 Go Core API。 */
export function getDb() {
  if (!env.DB) {
    throw new Error(
      "Cloudflare D1 binding `DB` is unavailable. Set the `d1` field in .openai/hosting.json to `DB` or let your control plane inject the real binding values before using the database."
    );
  }

  return drizzle(env.DB, { schema });
}
