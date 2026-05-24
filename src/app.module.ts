import { Module } from '@nestjs/common';
import { BullModule } from '@nestjs/bull';
import { PrismaService } from './prisma.service';
import { ChatwootModule } from './chatwoot/chatwoot.module';

@Module({
  imports: [
    BullModule.forRoot({
      redis: {
        host: process.env.REDIS_HOST || 'localhost',
        port: parseInt(process.env.REDIS_PORT || '6379'),
      },
    }),
    ChatwootModule,
  ],
  providers: [PrismaService],
  exports: [PrismaService],
})
export class AppModule {}
