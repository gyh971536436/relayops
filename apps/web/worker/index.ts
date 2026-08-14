/** 托管 Web 外壳使用的 Cloudflare Worker 入口。 */
import { handleImageOptimization, DEFAULT_DEVICE_SIZES, DEFAULT_IMAGE_SIZES } from "vinext/server/image-optimization";
import handler from "vinext/server/app-router-entry";

interface Fetcher {
  fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response>;
}

interface Env {
  ASSETS: Fetcher;
  IMAGES: {
    input(stream: ReadableStream): {
      transform(options: Record<string, unknown>): {
        output(options: { format: string; quality: number }): Promise<{ response(): Response }>;
      };
    };
  };
}

interface ExecutionContext {
  waitUntil(promise: Promise<unknown>): void;
  passThroughOnException(): void;
}

// 图片安全配置：带 .svg 后缀的资源默认跳过优化端点，直接由客户端请求。
// 如需让 SVG 经过带安全响应头的优化器，可在 next.config.js 中设置
// dangerouslyAllowSVG: true，并取消下面配置的注释。
// const imageConfig: ImageConfig = { dangerouslyAllowSVG: true };

const worker = {
  /** 托管入口：先处理图片优化，其余请求交给 Next App Router。 */
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/_vinext/image") {
      const allowedWidths = [...DEFAULT_DEVICE_SIZES, ...DEFAULT_IMAGE_SIZES];
      return handleImageOptimization(request, {
        /** 从 Worker ASSETS 绑定读取待优化的静态资源。 */
        fetchAsset: (path) => env.ASSETS.fetch(new Request(new URL(path, request.url))),
        /** 用 Cloudflare Images 按宽度和格式变换图片。 */
        transformImage: async (body, { width, format, quality }) => {
          const result = await env.IMAGES.input(body).transform(width > 0 ? { width } : {}).output({ format, quality });
          return result.response();
        },
      }, allowedWidths);
    }

    return handler.fetch(request, env, ctx);
  },
};

export default worker;
