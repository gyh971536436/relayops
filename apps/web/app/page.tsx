// page.tsx 是 Next.js 路由入口，负责挂载客户端控制台。
import { RelayOpsApp } from "./relayops-app";

/** 首页路由：挂载客户端 Incident 指挥台。 */
export default function Home() {
  return <RelayOpsApp />;
}
