import {
  HttpStatus,
  Injectable,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { DataSource, Repository } from 'typeorm';
import { Telemetry } from './entities/telemetry';
import APIResponse from 'src/common/utils/response';
import { LoggerService } from 'src/common/logger/logger.service';

/**
 * Stores Sunbird player telemetry events in a separate telemetry database.
 *
 * Optional: storage is enabled only when TELEMETRY_ENABLED=true (and the
 * TELEMETRY_POSTGRES_* settings are filled in). Otherwise the service starts
 * normally and POST /telemetry only acknowledges requests.
 * The telemetry table is created with database/telemetry/create-telemetry-table.sql.
 */
@Injectable()
export class TelemetryService implements OnModuleInit, OnModuleDestroy {
  private dataSource?: DataSource;
  private telemetryRepository?: Repository<Telemetry>;

  constructor(
    private readonly configService: ConfigService,
    private readonly loggerService: LoggerService,
  ) {}

  async onModuleInit() {
    const enabled =
      String(this.configService.get('TELEMETRY_ENABLED', 'false')).toLowerCase() ===
      'true';
    if (!enabled) {
      this.loggerService.log(
        'Telemetry storage disabled (TELEMETRY_ENABLED is not true); POST /telemetry only acknowledges requests.',
      );
      return;
    }
    const host = this.configService.get<string>('TELEMETRY_POSTGRES_HOST');
    if (!host) {
      this.loggerService.error(
        'TELEMETRY_ENABLED is true but TELEMETRY_POSTGRES_HOST is not set; telemetry events will not be stored.',
      );
      return;
    }
    const dataSource = new DataSource({
      type: 'postgres',
      host,
      port: Number(this.configService.get('TELEMETRY_POSTGRES_PORT', 5432)),
      database: this.configService.get<string>('TELEMETRY_POSTGRES_DATABASE'),
      username: this.configService.get<string>('TELEMETRY_POSTGRES_USERNAME'),
      password: this.configService.get<string>('TELEMETRY_POSTGRES_PASSWORD'),
      entities: [Telemetry],
    });
    try {
      await dataSource.initialize();
      this.dataSource = dataSource;
      this.telemetryRepository = dataSource.getRepository(Telemetry);
      this.loggerService.log('Telemetry storage enabled.');
    } catch (error) {
      // A telemetry database problem must not stop the tracking service.
      this.loggerService.error(
        'Telemetry database connection failed; telemetry events will not be stored.',
        error?.message,
      );
    }
  }

  async onModuleDestroy() {
    if (this.dataSource?.isInitialized) {
      await this.dataSource.destroy();
    }
  }

  async addTelemetryLog(createTelemetryDto: any, response: any, request: any) {
    const apiId = 'api.create.telemtry';

    if (!this.telemetryRepository) {
      // Storage disabled or unavailable: acknowledge so clients keep working.
      return response
        .status(HttpStatus.OK)
        .json({ message: 'Telemetry log created successfully' });
    }

    //read header value and assign to channel
    const channel = request.headers['x-channel-id'];
    try {
      const dataForInsert = createTelemetryDto.events.map((event: any) => {
        const telemetryData = new Telemetry();
        telemetryData.api_id = createTelemetryDto.id;
        telemetryData.ver = createTelemetryDto.ver;
        telemetryData.ets = createTelemetryDto.ets;
        telemetryData.params = createTelemetryDto.params;
        telemetryData.events = event;
        telemetryData.channel = channel;
        telemetryData.pid = event.context.channel;
        telemetryData.mid = event.mid;
        telemetryData.syncts = event.ets;

        return telemetryData;
      });

      const telemetryData = this.telemetryRepository.create(dataForInsert);
      const result = await this.telemetryRepository.save(telemetryData);

      return APIResponse.success(
        response,
        apiId,
        result,
        HttpStatus.OK,
        'Telemetry log created successfully',
      );
    } catch (error) {
      this.loggerService.error('Error while adding telemetry log', error?.message);
      return APIResponse.error(
        response,
        apiId,
        'Error while adding telemetry log',
        'BAD_REQUEST',
        HttpStatus.BAD_REQUEST,
      );
    }
  }
}
