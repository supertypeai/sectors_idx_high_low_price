import pandas as pd
from datetime import datetime, timedelta, date
import argparse
import json


from dotenv import load_dotenv
from supabase import create_client
import os

import logging
from importlib import reload

# Initiate log file
LOG_FILENAME = 'fetch_all_time_price.log'

def initiate_logging(LOG_FILENAME):
    reload(logging)

    formatLOG = '%(asctime)s - %(levelname)s: %(message)s'
    logging.basicConfig(filename=LOG_FILENAME,level=logging.INFO, format=formatLOG)
    logging.info('Program started')

PAGE_SIZE = 1000
OLDER_EXTREMES_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pre2020_extremes.json")

def fetch_all(query):
    # PostgREST caps a response at 1000 rows, so page through an ordered query
    rows = []
    while True:
        page = query.range(len(rows), len(rows) + PAGE_SIZE - 1).execute().data
        rows += page
        if len(page) < PAGE_SIZE:
            return rows

def clean_daily(rows):
    # Drop days without trades (suspensions, reference prices) and non-positive prices
    stock = pd.DataFrame(rows, columns=["date","high","low","volume"]).rename(columns={"date":"Date","high":"High","low":"Low"})
    stock = stock.dropna()
    stock = stock[(stock["High"] > 0) & (stock["Low"] > 0) & (stock["volume"] > 0)]
    stock["Date"] = pd.to_datetime(stock["Date"])

    return stock

def get_data(supabase, ticker):
    # Use idx_daily_data so the windows match the price chart on the site
    return clean_daily(fetch_all(supabase.table('idx_daily_data').select('date,high,low,volume').eq('symbol', ticker).order('date')))

def load_older_extremes():
    # Pre-2020 all time extremes, frozen on the split basis they had at basis_date
    with open(OLDER_EXTREMES_FILE) as f:
        data = json.load(f)
    return data["basis_date"], pd.DataFrame(data["rows"])

def fetch_applied_splits(supabase, basis_date):
    # idx_daily_data only changes when the split job stamps applied_on, which can lag the ex-date
    query = (supabase.table('idx_stock_split').select('symbol,date,split_ratio')
             .gt('date', basis_date).not_.is_('applied_on', 'null').order('symbol').order('date'))
    return pd.DataFrame(fetch_all(query), columns=['symbol','date','split_ratio'])

def adjust_for_splits(older, splits):
    # Apply splits that took effect after the basis date, so the frozen values follow the chart
    splits = splits[splits['split_ratio'] > 0]
    factor = splits.groupby('symbol')['split_ratio'].prod()
    older = older.copy()
    older['price'] = (older['price'] / older['symbol'].map(factor).fillna(1)).round().astype(int)
    # Like the daily data, a zero price is not a trade (KOPI's seed low is 0, a tiny low can round to 0)
    return older[older['price'] > 0]

def keep_older_extremes(new_df, older):
    # idx_daily_data starts at DAILY_START, so keep older all time extremes it cannot reproduce
    m = new_df.merge(older, on=['symbol','type'], suffixes=('','_old'))
    m = m[((m['type'] == 'all_time_high') & (m['price_old'] > m['price'])) |
          ((m['type'] == 'all_time_low') & (m['price_old'] < m['price']))]
    kept = m[['symbol','type','date_old','price_old']].rename(columns={'date_old':'date','price_old':'price'})
    rest = new_df.merge(m[['symbol','type']], how='left', indicator=True).query('_merge == "left_only"').drop('_merge', axis=1)
    return pd.concat([rest, kept], ignore_index=True)

def get_all_time_price(stock):
    ## Find the max value in 'high' column and min value in 'low' column
    max_high = stock['High'].max()
    min_low = stock['Low'].min()

    # Select rows with max in 'high' or min in 'low'
    stock_high = stock[(stock['High'] == max_high)][["Date","High"]].drop_duplicates(subset=['High'])
    stock_high.columns = ["date","price"]
    stock_high["type"] = "all_time_high"

    stock_low = stock[(stock['Low'] == min_low)][["Date","Low"]].drop_duplicates(subset=['Low'])
    stock_low.columns = ["date","price"]
    stock_low["type"] = "all_time_low"

    return stock_high,stock_low

def get_52w_price(stock):
    # Get 52_w_high and 52_w_low
    start_date = (pd.Timestamp.now().normalize() - timedelta(weeks=52))

    ## Filter the DataFrame for rows within the last 52 weeks
    df_52w = stock[stock['Date'] >= start_date]

    high_52w = df_52w['High'].max()
    low_52w = df_52w['Low'].min()

    # Select rows with max in 'high' or min in 'low'
    price_52w_high = df_52w[(df_52w['High'] == high_52w)][["Date","High"]].drop_duplicates(subset=['High'])
    price_52w_high.columns = ["date","price"]
    price_52w_high["type"] = "52_w_high"

    price_52w_low = df_52w[(df_52w['Low'] == low_52w)][["Date","Low"]].drop_duplicates(subset=['Low'])
    price_52w_low.columns = ["date","price"]
    price_52w_low["type"] = "52_w_low"

    return price_52w_high,price_52w_low

def get_90d_price(stock):
    # Get 90_d_high and 90_d_low
    start_date_week = (pd.Timestamp.now().normalize() - timedelta(days=90))

    ## Filter the DataFrame for rows within the last 52 weeks
    df_90d = stock[stock['Date'] >= start_date_week]

    high_90d = df_90d['High'].max()
    low_90d = df_90d['Low'].min()

    # Select rows with max in 'high' or min in 'low'
    price_90d_high = df_90d[(df_90d['High'] == high_90d)][["Date","High"]].drop_duplicates(subset=['High'])
    price_90d_high.columns = ["date","price"]
    price_90d_high["type"] = "90_d_high"

    price_90d_low = df_90d[(df_90d['Low'] == low_90d)][["Date","Low"]].drop_duplicates(subset=['Low'])
    price_90d_low.columns = ["date","price"]
    price_90d_low["type"] = "90_d_low"

    return price_90d_high,price_90d_low

def get_ytd_price(stock):
    # Get ytd_high and ytd_low
    start_date_ytd = f"{datetime.now().year}-01-01"

    ## Filter the DataFrame for rows within the last 52 weeks
    df_ytd = stock[stock['Date'] >= start_date_ytd]

    high_ytd = df_ytd['High'].max()
    low_ytd = df_ytd['Low'].min()

    # Select rows with max in 'high' or min in 'low'
    price_ytd_high = df_ytd[(df_ytd['High'] == high_ytd)][["Date","High"]].drop_duplicates(subset=['High'])
    price_ytd_high.columns = ["date","price"]
    price_ytd_high["type"] = "ytd_high"

    price_ytd_low = df_ytd[(df_ytd['Low'] == low_ytd)][["Date","Low"]].drop_duplicates(subset=['Low'])
    price_ytd_low.columns = ["date","price"]
    price_ytd_low["type"] = "ytd_low"

    return price_ytd_high,price_ytd_low

def main():
    # Initiate Supabase DB
    load_dotenv()
    url = os.getenv("SUPABASE_URL")
    key = os.getenv("SUPABASE_KEY")
    supabase = create_client(url, key)
    
    initiate_logging(LOG_FILENAME)

    parser = argparse.ArgumentParser(description="Batch Data")
    parser.add_argument('batch', type=int, help='Specify the batch you want to run (1-3')

    args = parser.parse_args()

    # Get active company list
    act_symbol = pd.DataFrame(fetch_all(supabase.table('idx_active_company_profile').select('symbol').order('symbol')))
    
    all_df = pd.DataFrame()

    if args.batch == 1:
        act_symbol = act_symbol.iloc[0:400,:]
    elif args.batch == 2:
        act_symbol = act_symbol.iloc[400:700,:]
    elif args.batch == 3:
        act_symbol = act_symbol.iloc[700:,:]
    
# Fetch historical all time price data for every stock
    for i in act_symbol["symbol"]:
        try:        
            stock = get_data(supabase, i)
            stock_high, stock_low = get_all_time_price(stock)
            price_52w_high, price_52w_low = get_52w_price(stock)
            price_90d_high, price_90d_low = get_90d_price(stock)
            price_ytd_high, price_ytd_low = get_ytd_price(stock)
            
            # Combine all price status data
            result = pd.concat([stock_high,stock_low,price_52w_high,price_52w_low,price_90d_high,price_90d_low,price_ytd_high,price_ytd_low])
            result["symbol"] = i
        
            result["price"] = result["price"].astype('int')
        
            result["date"] = result['date'].astype('str')
        
            result.reset_index(inplace=True,drop=True)
        
            all_df = pd.concat([all_df,result])
        
            print(f"Finish for stock {i}")
        except:
            print(f"🔴🔴Error for stock {i}🔴🔴")

    # Collect existing all time price data
    at_price_hist = pd.DataFrame(fetch_all(supabase.table('idx_all_time_price').select('*').order('symbol').order('type')))

    basis_date, older = load_older_extremes()
    splits = fetch_applied_splits(supabase, basis_date)
    all_df = keep_older_extremes(all_df, adjust_for_splits(older, splits))

    # Remove unchanged all time price data
    update_df = pd.merge(
        all_df, 
        at_price_hist, 
        how='left', 
        indicator=True
    ).query('_merge == "left_only"').drop('_merge', axis=1)
    
    # Upload the data into supabase
    for record in update_df.to_dict(orient="records"):
        try:
            supabase.table('idx_all_time_price').upsert(record).execute()
        except:
            print("Financial report for the symbol is already available in the database")
    
    logging.info(f"{update_df.shape[0]} data are updated on {date.today()}, the stocks are {update_df.to_json(orient='records')}")

if __name__ == "__main__":
    main()
