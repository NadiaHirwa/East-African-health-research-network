"""Country names as they appear in affiliations, for Stage 3.

Every variant is written in normalised form (lower case, no accents or
punctuation, as produced by match.normalize_col), and mapped to one country.
AFRICA lists the African countries; anything else found is outside Africa.
"""

AFRICA = {
    "Algeria": ["algeria"],
    "Angola": ["angola"],
    "Benin": ["benin"],
    "Botswana": ["botswana"],
    "Burkina Faso": ["burkina faso"],
    "Burundi": ["burundi"],
    "Cabo Verde": ["cabo verde", "cape verde"],
    "Cameroon": ["cameroon", "cameroun"],
    "Central African Republic": ["central african republic"],
    "Chad": ["chad"],
    "Comoros": ["comoros"],
    "DR Congo": ["democratic republic of the congo", "democratic republic of congo",
                 "dr congo", "drc", "rd congo", "congo kinshasa", "zaire"],
    "Congo": ["republic of the congo", "republic of congo", "congo brazzaville", "congo"],
    "Cote d'Ivoire": ["cote divoire", "ivory coast"],
    "Djibouti": ["djibouti"],
    "Egypt": ["egypt"],
    "Equatorial Guinea": ["equatorial guinea"],
    "Eritrea": ["eritrea"],
    "Eswatini": ["eswatini", "swaziland"],
    "Ethiopia": ["ethiopia"],
    "Gabon": ["gabon"],
    "Gambia": ["the gambia", "gambia"],
    "Ghana": ["ghana"],
    "Guinea": ["guinea", "guinee"],
    "Guinea-Bissau": ["guinea bissau"],
    "Kenya": ["kenya"],
    "Lesotho": ["lesotho"],
    "Liberia": ["liberia"],
    "Libya": ["libya"],
    "Madagascar": ["madagascar"],
    "Malawi": ["malawi"],
    "Mali": ["mali"],
    "Mauritania": ["mauritania"],
    "Mauritius": ["mauritius"],
    "Morocco": ["morocco", "maroc"],
    "Mozambique": ["mozambique"],
    "Namibia": ["namibia"],
    "Niger": ["niger"],
    "Nigeria": ["nigeria"],
    "Rwanda": ["rwanda"],
    "Sao Tome and Principe": ["sao tome and principe", "sao tome"],
    "Senegal": ["senegal"],
    "Seychelles": ["seychelles"],
    "Sierra Leone": ["sierra leone"],
    "Somalia": ["somalia", "somaliland"],
    "South Africa": ["south africa", "rsa"],
    "South Sudan": ["south sudan"],
    "Sudan": ["sudan"],
    "Tanzania": ["tanzania", "united republic of tanzania", "zanzibar", "tanganyika"],
    "Togo": ["togo"],
    "Tunisia": ["tunisia"],
    "Uganda": ["uganda"],
    "Zambia": ["zambia"],
    "Zimbabwe": ["zimbabwe"],
}

# Cities that often stand for the country when an affiliation does not name it.
EAST_AFRICAN_CITIES = {
    "Rwanda": ["kigali", "butare", "huye", "musanze", "ruhengeri", "butaro", "rwinkwavu"],
    "Kenya": ["nairobi", "kisumu", "kilifi", "eldoret", "mombasa", "kericho", "thika", "nakuru"],
    "Uganda": ["kampala", "entebbe", "mbarara", "gulu", "jinja", "mbale", "kalisizo", "masaka"],
    "Tanzania": ["dar es salaam", "moshi", "mwanza", "ifakara", "arusha", "dodoma", "morogoro",
                 "bagamoyo", "muheza"],
    "Burundi": ["bujumbura", "gitega", "ngozi"],
}

OUTSIDE_AFRICA = {
    "United States": ["usa", "united states", "united states of america",
                      # state names: many US affiliations end with the state only
                      "alabama", "alaska", "arizona", "arkansas", "california", "colorado",
                      "connecticut", "delaware", "florida", "hawaii", "idaho", "illinois",
                      "indiana", "iowa", "kansas", "kentucky", "louisiana", "maine", "maryland",
                      "massachusetts", "michigan", "minnesota", "mississippi", "missouri",
                      "montana", "nebraska", "nevada", "new hampshire", "new jersey",
                      "new mexico", "new york", "north carolina", "north dakota", "ohio",
                      "oklahoma", "oregon", "pennsylvania", "rhode island", "south carolina",
                      "south dakota", "tennessee", "texas", "utah", "vermont", "virginia",
                      "washington", "west virginia", "wisconsin", "wyoming", "puerto rico"],
    "United Kingdom": ["uk", "united kingdom", "england", "scotland", "wales",
                       "northern ireland", "great britain"],
    "Canada": ["canada"], "Mexico": ["mexico"], "Brazil": ["brazil", "brasil"],
    "Argentina": ["argentina"], "Chile": ["chile"], "Colombia": ["colombia"], "Peru": ["peru"],
    "Ecuador": ["ecuador"], "Bolivia": ["bolivia"], "Venezuela": ["venezuela"],
    "Uruguay": ["uruguay"], "Paraguay": ["paraguay"], "Cuba": ["cuba"], "Haiti": ["haiti"],
    "Dominican Republic": ["dominican republic"], "Jamaica": ["jamaica"],
    "Guatemala": ["guatemala"], "Honduras": ["honduras"], "Nicaragua": ["nicaragua"],
    "Costa Rica": ["costa rica"], "Panama": ["panama"], "El Salvador": ["el salvador"],
    "Trinidad and Tobago": ["trinidad and tobago", "trinidad"], "Barbados": ["barbados"],
    "Ireland": ["ireland"], "France": ["france"], "Germany": ["germany", "deutschland"],
    "Netherlands": ["netherlands", "the netherlands", "holland"], "Belgium": ["belgium"],
    "Luxembourg": ["luxembourg"], "Switzerland": ["switzerland", "suisse", "schweiz"],
    "Austria": ["austria"], "Italy": ["italy", "italia"], "Spain": ["spain", "espana"],
    "Portugal": ["portugal"], "Denmark": ["denmark"], "Sweden": ["sweden"],
    "Norway": ["norway"], "Finland": ["finland"], "Iceland": ["iceland"], "Poland": ["poland"],
    "Czechia": ["czech republic", "czechia"], "Slovakia": ["slovakia"], "Hungary": ["hungary"],
    "Romania": ["romania"], "Bulgaria": ["bulgaria"], "Greece": ["greece"],
    "Croatia": ["croatia"], "Serbia": ["serbia"], "Slovenia": ["slovenia"],
    "Bosnia and Herzegovina": ["bosnia and herzegovina", "bosnia"], "Albania": ["albania"],
    "North Macedonia": ["north macedonia", "macedonia"], "Montenegro": ["montenegro"],
    "Kosovo": ["kosovo"], "Estonia": ["estonia"], "Latvia": ["latvia"],
    "Lithuania": ["lithuania"], "Ukraine": ["ukraine"], "Belarus": ["belarus"],
    "Russia": ["russia", "russian federation"], "Moldova": ["moldova"], "Cyprus": ["cyprus"],
    "Malta": ["malta"], "Turkey": ["turkey", "turkiye"], "Georgia": ["georgia"],
    "Armenia": ["armenia"], "Azerbaijan": ["azerbaijan"],
    "China": ["china", "peoples republic of china", "pr china"], "Hong Kong": ["hong kong"],
    "Taiwan": ["taiwan"], "Japan": ["japan"],
    "South Korea": ["south korea", "republic of korea", "korea"], "Mongolia": ["mongolia"],
    "India": ["india"], "Pakistan": ["pakistan"], "Bangladesh": ["bangladesh"],
    "Sri Lanka": ["sri lanka"], "Nepal": ["nepal"], "Bhutan": ["bhutan"],
    "Afghanistan": ["afghanistan"], "Iran": ["iran"], "Iraq": ["iraq"], "Israel": ["israel"],
    "Palestine": ["palestine", "west bank", "gaza"], "Jordan": ["jordan"],
    "Lebanon": ["lebanon"], "Syria": ["syria"], "Saudi Arabia": ["saudi arabia"],
    "Yemen": ["yemen"], "Oman": ["oman"],
    "United Arab Emirates": ["united arab emirates", "uae"], "Qatar": ["qatar"],
    "Kuwait": ["kuwait"], "Bahrain": ["bahrain"], "Kazakhstan": ["kazakhstan"],
    "Uzbekistan": ["uzbekistan"], "Kyrgyzstan": ["kyrgyzstan"], "Tajikistan": ["tajikistan"],
    "Thailand": ["thailand"], "Vietnam": ["vietnam", "viet nam"], "Cambodia": ["cambodia"],
    "Laos": ["laos", "lao pdr"], "Myanmar": ["myanmar", "burma"], "Malaysia": ["malaysia"],
    "Singapore": ["singapore"], "Indonesia": ["indonesia"], "Philippines": ["philippines"],
    "Timor-Leste": ["timor leste"], "Australia": ["australia"],
    "New Zealand": ["new zealand"], "Papua New Guinea": ["papua new guinea"], "Fiji": ["fiji"],
}

# Two-letter US state codes, accepted only at the end of an affiliation
# ("Seattle, WA" or "Bethesda, MD 20892").
US_STATE_CODES = (
    "AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH "
    "NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY").split()


def variant_map():
    """{normalised variant: country}, cities included."""
    out = {}
    for table in (AFRICA, OUTSIDE_AFRICA, EAST_AFRICAN_CITIES):
        for country, variants in table.items():
            for v in variants:
                out.setdefault(v, country)
    return out
