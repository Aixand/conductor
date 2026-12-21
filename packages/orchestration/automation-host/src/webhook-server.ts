import "reflect-metadata";
import type { IncomingMessage, Server } from "node:http";
import {
  Controller,
  HttpCode,
  HttpException,
  Module,
  Param,
  Post,
  type RawBodyRequest,
  Req,
} from "@nestjs/common";
import { NestFactory } from "@nestjs/core";
import type { NestExpressApplication } from "@nestjs/platform-express";
import {
  WebhookError,
  type WebhookInbox,
  webhookBodyLimit,
} from "./webhooks.js";

export async function startWebhookServer(inbox: WebhookInbox, port: number) {
  @Controller("v1/webhooks")
  class WebhooksController {
    @Post(":channel")
    @HttpCode(202)
    accept(
      @Param("channel") channel: string,
      @Req() request: RawBodyRequest<IncomingMessage>,
    ) {
      if (!request.rawBody)
        throw new HttpException({ code: "json_body_required" }, 415);
      try {
        return inbox.accept(
          channel,
          request.headers["x-conductor-timestamp"],
          request.headers["x-conductor-signature"],
          request.rawBody,
        );
      } catch (error) {
        if (error instanceof WebhookError)
          throw new HttpException({ code: error.code }, error.status);
        throw error;
      }
    }
  }

  @Module({ controllers: [WebhooksController] })
  class WebhooksModule {}

  const app = await NestFactory.create<NestExpressApplication>(WebhooksModule, {
    rawBody: true,
    abortOnError: false,
    logger: false,
  });
  app.useBodyParser("raw", {
    type: "application/json",
    limit: webhookBodyLimit,
    inflate: false,
  });
  const server: Server = app.getHttpServer();
  server.headersTimeout = 10_000;
  server.requestTimeout = 15_000;
  try {
    await app.listen(port, "127.0.0.1");
    return app;
  } catch (error) {
    await app.close();
    throw error;
  }
}
