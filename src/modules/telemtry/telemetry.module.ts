import { Module } from '@nestjs/common';
import { TelemetryController } from './telemetry.controller';
import { TelemetryService } from './telemetry.service';
import { LoggerService } from 'src/common/logger/logger.service';

// Telemetry storage is optional: TelemetryService opens its own connection to the
// telemetry database only when TELEMETRY_ENABLED=true.
@Module({
  controllers: [TelemetryController],
  providers: [TelemetryService, LoggerService],
  exports: [TelemetryService],
})
export class TelemetryModule {}
