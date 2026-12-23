#!/usr/bin/env python3
import singer
from singer import utils

from tap_tiktok_ads.client import TikTokClient
from tap_tiktok_ads.discover import discover
from tap_tiktok_ads.sync import sync

REQUIRED_CONFIG_KEYS = ['start_date', 'access_token', 'accounts']
LOGGER = singer.get_logger()


@utils.handle_top_exception(LOGGER)
def main():
    # Parse command line arguments
    args = utils.parse_args(REQUIRED_CONFIG_KEYS)

    # get comma-separated string of accounts
    accounts = args.config['accounts'].replace(" ", "")
    # raise error if no accounts is passed
    if not accounts:
        raise Exception("Please provide atleast 1 Account ID.")
    try:
        # create list of accounts
        # typecasting account to determine string is an integer
        accounts_list = [str(int(account)) for account in accounts.split(",")]
    except ValueError:
        raise Exception("Provided list of account IDs contains invalid IDs. Kindly check your Account IDs.") from None
    # update string to list in the config
    args.config['accounts'] = accounts_list

    with TikTokClient(access_token=args.config['access_token'],
                      advertiser_id=args.config['accounts'],
                      sandbox=args.config.get('sandbox', "false"),
                      request_timeout=args.config.get('request_timeout'),
                      config=args.config,
                      config_path=getattr(args, 'config_path', None)) as tik_tok_client:

        # If discover flag was passed, run discovery mode and dump output to stdout
        if args.discover:
            catalog = discover(tik_tok_client)
            catalog.dump()
        # Otherwise run in sync mode
        else:
            if args.catalog:
                catalog = args.catalog
            else:
                catalog = discover(tik_tok_client)
            sync(tik_tok_client, args.config, args.state, catalog)


if __name__ == "__main__":
    main()
