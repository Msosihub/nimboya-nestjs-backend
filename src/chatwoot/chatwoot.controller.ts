import { Controller, Post, Body, Res, HttpStatus } from '@nestjs/common';
import { Response } from 'express';
import { InjectQueue } from '@nestjs/bull';
import { Queue } from 'bull';
import { PrismaService } from '../prisma.service';
import { HttpService } from '@nestjs/axios';
import { firstValueFrom } from 'rxjs';

// This controller handles incoming webhooks from Chatwoot and also provides an endpoint to initialize chats.
// It uses a strict interface for the webhook payload to ensure type safety and clarity in the code.

// 🛡️ Define a strict explicit interface instead of using "any"
interface ChatwootWebhookPayload {
  event: string;
  message_type: string;
  content: string;
  id: number;
  conversation: {
    id: number;
  };
}

interface ChatInitPayload {
  buyerId: string;
  supplierUserId: string;
  productId: string;
  quantity?: number;
  notes?: string;
}

// 🆕 Type Footprint for Outgoing Messages from your Next.js Frontend UI
interface MessagePayload {
  conversationId: string;
  chatwootConversationId: number;
  senderId: string;
  content: string;
}

@Controller('chatwoot')
export class ChatwootController {
  constructor(
    @InjectQueue('chatwoot-sync') private chatwootQueue: Queue,
    private prisma: PrismaService,
    private httpService: HttpService,
  ) {}

  @Post('initialize')
  async initializeChat(@Body() body: ChatInitPayload, @Res() res: Response) {
    await this.chatwootQueue.add('initiate-b2b-chat', body);
    return res.status(HttpStatus.ACCEPTED).json({ queued: true });
  }

  // 🆕 POST ENDPOINT: Receives client-side buyer chat messages from Next.js UI
  @Post('message')
  async sendOutgoingMessage(
    @Body() body: MessagePayload,
    @Res() res: Response,
  ) {
    const { conversationId, chatwootConversationId, senderId, content } = body;

    try {
      // 1. Save message directly into your shared PostgreSQL database
      const localMessage = await this.prisma.message.create({
        data: {
          conversationId,
          senderId,
          content,
          seen: true, // Sender has already seen their own message
        },
      });

      // 2. Dispatch message payload to the hosted Chatwoot Server
      const cwUrl =
        process.env.CHATWOOT_API_URL || 'http://nimboya-chatwoot-web:3000';
      const cwToken = process.env.CHATWOOT_BOT_TOKEN;
      const accountId = '1';

      const cwMessageRes = await firstValueFrom(
        this.httpService.post(
          `${cwUrl}/api/v1/accounts/${accountId}/conversations/${chatwootConversationId}/messages`,
          {
            content: content,
            message_type: 'incoming', // Incoming relative to the Chatwoot Agent console view panel
            private: false,
          },
          { headers: { api_access_token: cwToken } },
        ),
      );

      // 3. Attach Chatwoot's tracking ID to our database record to prevent double webhook processing loops
      await this.prisma.message.update({
        where: { id: localMessage.id },
        data: { chatwootMessageId: cwMessageRes.data.id },
      });

      return res
        .status(HttpStatus.CREATED)
        .json({ success: true, messageId: localMessage.id });
    } catch (err: unknown) {
      const errorMessage =
        err instanceof Error
          ? err.message
          : 'Unknown integration engine failure';
      console.error(
        'Failed to route user message outwards to Chatwoot API:',
        errorMessage,
      );
      return res
        .status(HttpStatus.INTERNAL_SERVER_ERROR)
        .json({ error: 'Imefeli kutuma ujumbe' });
    }
  }

  @Post('webhook')
  async handleWebhook(
    @Body() payload: ChatwootWebhookPayload,
    @Res() res: Response,
  ) {
    if (
      payload.event === 'message_created' &&
      payload.message_type === 'outgoing'
    ) {
      const chatwootConvId = payload.conversation.id;
      const content = payload.content;
      const messageId = payload.id;

      const localConv = await this.prisma.conversation.findUnique({
        where: { chatwootConversationId: chatwootConvId },
      });

      if (localConv) {
        const newMessage = await this.prisma.message.create({
          data: {
            conversationId: localConv.id,
            senderId: localConv.supplierId,
            content: content,
            chatwootMessageId: messageId,
            seen: false,
          },
        });

        const crossoverUrl = `https://nimboya.com`;
        const secretToken = process.env.INTERNAL_SHARED_SECRET || '';

        try {
          await firstValueFrom(
            this.httpService.post(
              crossoverUrl,
              {
                receiverId: localConv.buyerId,
                message: newMessage,
              },
              {
                headers: { 'x-nimboya-internal-key': secretToken },
              },
            ),
          );
        } catch (err: unknown) {
          const errorMessage =
            err instanceof Error
              ? err.message
              : 'Unknown network connection error';
          console.error(
            'Failed to notify Vercel frontend pipeline:',
            errorMessage,
          );
        }
      }
    }
    return res.status(HttpStatus.OK).send({ success: true });
  }
}
