import { Module } from '@nestjs/common';
import { BullModule } from '@nestjs/bull';
import { HttpModule } from '@nestjs/axios';
import { ChatwootProcessor } from './chatwoot.processor';
import { ChatwootController } from './chatwoot.controller';
import { PrismaService } from '../prisma.service';

// This module integrates Chatwoot with our NestJS backend.
//  It sets up a Bull queue for asynchronous processing of chat-related tasks,
// defines a controller to handle incoming webhooks and chat initialization requests,
//  and provides a processor to manage the background tasks related to Chatwoot synchronization.
// The PrismaService is injected to allow database interactions for user and conversation management in relation to Chatwoot contacts and conversations.

@Module({
  imports: [
    HttpModule,
    BullModule.registerQueue({
      name: 'chatwoot-sync',
    }),
  ],
  controllers: [ChatwootController],
  providers: [ChatwootProcessor, PrismaService],
})
export class ChatwootModule {}
