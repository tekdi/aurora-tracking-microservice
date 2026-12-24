import { Controller, Post, Body, Req, Res } from '@nestjs/common';
import { TelemetryService } from './telemetry.service';
import {
  ApiOkResponse,
  ApiInternalServerErrorResponse,
  ApiBadRequestResponse,
} from '@nestjs/swagger';
import { Request, Response } from 'express';

@Controller('telemetry')
export class TelemetryController {
  constructor(private readonly telemetryService: TelemetryService) {}

  @ApiOkResponse({ description: 'Telemetry log created successfully' })
  @ApiInternalServerErrorResponse({ description: 'Internal Server Error.' })
  @ApiBadRequestResponse({ description: 'Bad Request.' })
  @Post()
  async addEventLog(
    @Body() createTelemetryDto: any,
    @Res() response: Response,
    @Req() request: Request,
  ) {
    // Stores the events when telemetry storage is configured; otherwise only acknowledges.
    return this.telemetryService.addTelemetryLog(createTelemetryDto, response, request);
  }
}
