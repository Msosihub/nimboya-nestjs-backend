// This background processor constructs customer
// contacts and chat contexts asynchronously, preventing timeouts on your server.
import { Processor, Process } from '@nestjs/bull';
import { Job } from 'bull';
import { PrismaService } from '../prisma.service';
import { HttpService } from '@nestjs/axios';
import { firstValueFrom } from 'rxjs';

// The ChatwootProcessor class is responsible for handling background jobs related to Chatwoot synchronization.
// It listens to the 'chatwoot-sync' queue and processes tasks such as initializing chats and managing customer contacts in Chatwoot.
// By offloading these tasks to a background processor, we can ensure that our main application remains responsive and does not experience timeouts when interacting with the Chatwoot API or performing database operations related to chat management.

@Processor('chatwoot-sync')
export class ChatwootProcessor {
  constructor(
    private prisma: PrismaService,
    private httpService: HttpService,
  ) {}

  private cwUrl =
    process.env.CHATWOOT_API_URL || 'http://nimboya-chatwoot-web:3000';
  private cwToken = process.env.CHATWOOT_BOT_TOKEN;
  private accountId = '1';

  @Process('initiate-b2b-chat')
  async handleChatInitialization(
    job: Job<{
      buyerId: string;
      supplierUserId: string;
      productId: string;
      quantity?: number;
      notes?: string;
    }>,
  ) {
    const { buyerId, supplierUserId, productId, quantity, notes } = job.data;

    const buyer = await this.prisma.user.findUnique({ where: { id: buyerId } });
    if (!buyer) return;

    // 1. Create or verify customer identity card
    let chatwootContactId = buyer.chatwootContactId;
    if (!chatwootContactId) {
      try {
        const contactRes = await firstValueFrom(
          this.httpService.post(
            `${this.cwUrl}/api/v1/accounts/${this.accountId}/contacts`,
            {
              name: buyer.name,
              identifier: buyer.id,
              email: buyer.email || `${buyer.id}@nimboya.com`,
            },
            { headers: { api_access_token: this.cwToken } },
          ),
        );
        chatwootContactId = contactRes.data.payload.contact.id;
        await this.prisma.user.update({
          where: { id: buyerId },
          data: { chatwootContactId },
        });
      } catch (err) {
        console.error('Contact error:', err.response?.data || err.message);
        throw err;
      }
    }

    // 2. Create internal conversation record
    let conversation = await this.prisma.conversation.findUnique({
      where: { buyerId_supplierId: { buyerId, supplierId: supplierUserId } },
    });
    if (!conversation) {
      conversation = await this.prisma.conversation.create({
        data: { buyerId, supplierId: supplierUserId, productId },
      });
    }

    // 3. Mount B2B Inquiry details
    if (quantity) {
      await this.prisma.inquiry.create({
        data: {
          conversationId: conversation.id,
          productId,
          quantity,
          details: notes,
          status: 'PENDING',
        },
      });
    }

    // 4. Provision remote instance context mapping
    if (!conversation.chatwootConversationId && chatwootContactId) {
      try {
        const supplier = await this.prisma.user.findUnique({
          where: { id: supplierUserId },
        });
        const inboxId = process.env.CHATWOOT_INBOX_ID || '1';

        const convRes = await firstValueFrom(
          this.httpService.post(
            `${this.cwUrl}/api/v1/accounts/${this.accountId}/conversations`,
            {
              source_id: conversation.id,
              inbox_id: parseInt(inboxId),
              contact_id: chatwootContactId,
              assignee_id: supplier?.chatwootAgentId || undefined,
            },
            { headers: { api_access_token: this.cwToken } },
          ),
        );

        await this.prisma.conversation.update({
          where: { id: conversation.id },
          data: { chatwootConversationId: convRes.data.id },
        });

        // Push immediate contextual metadata
        const product = await this.prisma.product.findUnique({
          where: { id: productId },
        });
        if (product) {
          await firstValueFrom(
            this.httpService.post(
              `${this.cwUrl}/api/v1/accounts/${this.accountId}/conversations/${convRes.data.id}/messages`,
              {
                content: `🛒 **Inquiry ya Bidhaa**\nJina: ${product.name}\nBei: TSh ${product.price}\nIdadi: ${quantity || 1}\nMaelezo: ${notes || 'Hamna'}\nKiungo: https://nimboya.com{product.slug}`,
                message_type: 'template',
                private: false,
              },
              { headers: { api_access_token: this.cwToken } },
            ),
          );
        }
      } catch (err) {
        console.error(
          'Conversation failure:',
          err.response?.data || err.message,
        );
      }
    }
  }
}
