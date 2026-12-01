import marimo

__generated_with = "0.19.9"
app = marimo.App(width="medium")


@app.cell
def _():
    import marimo
    import pandas as pd
    import regex
    from rapidfuzz import process

    return pd, process


@app.cell
def _():
    #Import config files
    from config.settings import RAW_DATA_PATH
    from config.logging_config import get_logger


    return (RAW_DATA_PATH,)


@app.cell
def _(RAW_DATA_PATH, pd):
    def validateInData():
        df= pd.read_csv(RAW_DATA_PATH)
        print(df.info())
        if not isinstance(df, pd.DataFrame):
            raise TypeError(f"Not a pandas DataFrame. It is a {df}")

        if df.shape[1]<=3 or df.shape[0]<=200:
            raise ValueError(f"Has less than 3 columns and 200 rows")

        required_col=["Symbol","Name","Market Cap"]
        missing_col = []
        for col in required_col:
            if col not in df.columns:
                missing_col.append(col)

        if missing_col:
            raise ValueError(f"Missing column: {missing_col}")
        return df

    validated_data=validateInData()
    print(validated_data.head())
    return (validateInData,)


@app.cell
def _(pd, validateInData):
    def check_unique_data():
        df=validateInData()
        return pd.Series(df['Symbol'].unique())
    unique_data=check_unique_data()
    print(unique_data[0:50])
    print(type(unique_data))
    return (check_unique_data,)


@app.cell
def _(check_unique_data, process):
    def similar_name_groups():
        df=check_unique_data()
        symbols=df.tolist()
        auto_group= {}
        for name in symbols:
            if auto_group:
                match, score,_ =process.extractOne(name,list(auto_group.keys()))
                if score > 80:
                    auto_group[match].append(name)
                else:
                    auto_group[name]=[name]
            else:
                auto_group[name]=[name]
        clean_ref_list = list(auto_group.keys())
        return clean_ref_list
    ref_list = similar_name_groups()
    print(ref_list)
    return (similar_name_groups,)


@app.cell
def _(check_unique_data, pd, process, similar_name_groups):
    def get_best_match():
        messy_names = pd.Series(check_unique_data())
        group_names = similar_name_groups()

        clean_match = messy_names.apply(lambda x:pd.Series(process.extractOne(x, group_names)[:2]))
        clean_match.columns=["Best_match", "score"]

        #Add messy column right inside the function
        clean_match.insert(0, "messy_names", messy_names.values)
        return clean_match
    clean =get_best_match()
    print(clean[0:50])



        #clean_match = messy_names.apply(lambda x:pd.Series(process.extractOne(x,clean_single_names)[:2]))
        #clean_match = clean_match.reset_index()
        #clean_match.columns=["messy_names","Best_match", "score"]
        #return clean_match
    #mess_names =check_unique_data()
    #clean_names =similar_name_groups()
    #clean=get_best_match(mess_names, clean_names)
    #print(clean[0:50])
    return (get_best_match,)


@app.cell
def _(get_best_match):
    def group_best_match():
        df = get_best_match()
        #Sort by the highest score in the group
        sort_best_match = df.sort_values("score", ascending=False)

        #pick the first row in each group
        df_group = (sort_best_match.groupby("Best_match").first().reset_index())
        return df_group

    single_name=group_best_match()
    print(single_name)
    return (group_best_match,)


@app.cell
def _(group_best_match):
    def all_symbols_variants():
        result=group_best_match()
        df_groups_full = (result.sort_values("score", ascending=False).
            groupby("Best_match").
            agg(best_score=("score","min"),
                top_match=("messy_names","first"),
                all_variants=("messy_names", list),
                count =("messy_names", "count")
               ).reset_index())
        return df_groups_full
    summary=all_symbols_variants()
    print(summary)
    return


@app.cell
def _():
    listNames= ['agielent technologies inc Common Stock', "Apple inc. Common Stock"]
    suffix_to_remove=['Common Stock', 'iNc',]
    listNames= [names.lower() for names in listNames]
    suffix_to_remove = [names.lower() for names in suffix_to_remove]
    #Cleaning function

    def clean_company_name(name):
        cleaned= name.lower()

        for suffix in suffix_to_remove:
            cleaned=cleaned.replace(suffix, "")

        cleaned=" ".join(cleaned.split())
        return cleaned.strip('.,')
    cleaned_names=[clean_company_name(name) for name in listNames]
    #Result

    print(f"Before")
    for name in listNames:
        print(" ", name)
    print(f"\nAfter:")
    for name in cleaned_names:
        print(" ", name)
    return


@app.cell
def _():
    from rapidfuzz import fuzz

    # Our test strings
    name_1 = "Argan Inc"
    name_2 = "Argan Inc. Common Stock"

    # 1. Basic Ratio (Strict)
    # Expect a lower score because of the extra "Common Stock" characters.
    score_simple = fuzz.ratio(name_1, name_2)

    # 2. Partial Ratio (Looking for the 'needle' in the 'haystack')
    # Expect a very high score (100) because "Argan Inc" is right at the start.
    score_partial = fuzz.partial_ratio(name_1, name_2)

    # 3. Token Set Ratio (The Smartest for Financial Names)
    # Expect a 100 because it realizes the "core" tokens are identical.
    score_token = fuzz.token_set_ratio(name_1, name_2)

    print(f"Simple Ratio: {score_simple}")
    print(f"Partial Ratio: {score_partial}")
    print(f"Token Set Ratio: {score_token}")
    return


@app.cell
def _():
    import re

    def clean_financial_name(text):
        """
        A gentle cleaner to prepare names for RapidFuzz.
        """
        if not isinstance(text, str):
            return ""
    
        # 1. Lowercase
        text = text.lower()
    
        # 2. Standardize legal suffixes (The "Incorporated" to "inc" trick)
        # This uses a simple 'replace' logic
        text = text.replace("incorporated", "inc")
        text = text.replace("corporation", "corp")
    
        # 3. Remove punctuation (dots, commas, dashes)
        # We use a 'regular expression' to find anything that isn't a letter or number
        text = re.sub(r'[^a-z0-9\s]', '', text)
    
        # 4. Remove extra spaces
        text = " ".join(text.split())
    
        return text

    # Let's test it:
    test_name = "Argan Inc., Common Stock"
    cleaned = clean_financial_name(test_name)
    print(f"Original: {test_name}")
    print(f"Cleaned:  {cleaned}")
    return


if __name__ == "__main__":
    app.run()
