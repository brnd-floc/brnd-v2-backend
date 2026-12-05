import { describe, it, expect } from "@jest/globals";
import { blockedSeasonWrite, SEASON_CLOSE_AT, seasonClosed } from './season-closure';

describe('Season 2 archive cutoff', () => {
  it('starts exactly at 17:00 UTC', () => {
    expect(seasonClosed(SEASON_CLOSE_AT - 1)).toBe(false);
    expect(seasonClosed(SEASON_CLOSE_AT)).toBe(true);
  });
  it.each(['/blockchain-service/authorize-vote','/blockchain-service/claim-reward','/brand-service/verify-share','/blockchain-service/podium/claim-signature','/blockchain-service/level-up','/brand-service/request','/admin-service/brands'])('closes %s only after cutoff', path => {
    expect(blockedSeasonWrite('POST',path,SEASON_CLOSE_AT-1)).toBe(false);
    expect(blockedSeasonWrite('POST',path,SEASON_CLOSE_AT)).toBe(true);
  });
  it.each(['/auth-service/logout','/airdrop-service/claim-signature','/brand-service/brand/10/withdraw','/blockchain-service/podium/claim-fees-signature','/blockchain-service/submit-vote'])('preserves %s',path => {
    expect(blockedSeasonWrite('POST',path,SEASON_CLOSE_AT)).toBe(false);
  });
  it('preserves read endpoints', () => {
    expect(blockedSeasonWrite('GET','/brand-service/list',SEASON_CLOSE_AT)).toBe(false);
  });
});
