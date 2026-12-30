"""Generates sql/01_schema_and_records.sql: 60 synthetic party records for 26 fictional companies."""
# (entity_id, CRM record, BILLING record, optional 2nd BILLING record); each record = (name, address, contact)
E = [
 ('E01', ('Northwind Traders Inc.', '410 Elliott Ave W, Seattle, WA 98119', 'orders@northwindtraders.com · food wholesale'),
         ('NORTHWIND TRADERS', 'PO Box 3381, Seattle WA 98119', 'ap@northwindtraders.com'),
         ('Northwind Traders - Tacoma DC', '2200 Port of Tacoma Rd, Tacoma, WA 98421', 'tacoma@northwindtraders.com')),
 ('E02', ('Northwind Logistics LLC', '88 S Spokane St, Seattle, WA 98134', 'dispatch@northwind-logistics.com · trucking'),
         ('NORTHWIND LOGISTICS', '88 South Spokane Street, Seattle WA', 'billing@northwind-logistics.com'), None),
 ('E03', ('Bluebird Dental Group', '1201 S Lamar Blvd, Austin, TX 78704', 'frontdesk@bluebirddental.com · dental clinics'),
         ('BLUEBIRD DENTAL GRP PLLC', '1201 South Lamar Blvd Ste 300, Austin TX', 'accounts@bluebirddental.com'), None),
 ('E04', ('Bluebird Dental Lab', '7800 Shoal Creek Blvd, Austin, TX 78757', 'cases@bluebirdlab.com · crowns and dentures lab'),
         ('BLUEBIRD DENTAL LABORATORY', '7800 Shoal Crk Blvd, Austin TX 78757', 'invoices@bluebirdlab.com'), None),
 ('E05', ('Summit Ridge Construction Co.', '3100 Brighton Blvd, Denver, CO 80216', 'bids@summitridgebuild.com · general contractor'),
         ('SUMMIT RIDGE CONSTR', '3100 Brighton Blvd, Denver CO 80216', 'ap@summitridgebuild.com'),
         ('Summit Ridge Construction (Boulder yard)', '5505 Valmont Rd, Boulder, CO 80301', 'boulder@summitridgebuild.com')),
 ('E06', ('Summit Ridge Realty', '1550 Wewatta St, Denver, CO 80202', 'hello@summitridgerealty.com · residential brokerage'),
         ('SUMMIT RIDGE REALTY GROUP', '1550 Wewatta Street #200, Denver CO', 'finance@summitridgerealty.com'), None),
 ('E07', ('Harbor Point Marine Supply', '2727 Shelter Island Dr, San Diego, CA 92106', 'parts@harborpointmarine.com · boat parts'),
         ('HARBOR PT MARINE', '2727 Shelter Is Dr, San Diego CA', 'ar@harborpointmarine.com'), None),
 ('E08', ('Harbor Point Medical Center', '4060 Fourth Ave, San Diego, CA 92103', 'purchasing@harborpointmed.org · hospital'),
         ('HARBOR POINT MED CTR', '4060 4th Avenue, San Diego CA 92103', 'supplychain@harborpointmed.org'),
         ('Harbor Point Medical - Imaging', '4077 Fifth Ave, San Diego, CA 92103', 'imaging@harborpointmed.org')),
 ('E09', ('Cedar & Pine Furniture', '1020 SE 7th Ave, Portland, OR 97214', 'sales@cedarandpine.com · furniture retail'),
         ('CEDAR AND PINE FURNITURE CO', '1020 Southeast 7th Ave, Portland OR', 'ap@cedarandpine.com'), None),
 ('E10', ('CedarPine Cabinets', '9400 SW Barnes Rd, Portland, OR 97225', 'shop@cedarpinecabinets.com · custom cabinetry'),
         ('CEDARPINE CABINETS LLC', '9400 SW Barnes Road, Portland OR 97225', 'books@cedarpinecabinets.com'), None),
 ('E11', ('Quillon Analytics', '500 Boylston St, Boston, MA 02116', 'team@quillon.io · data consulting'),
         ('QUILLON ANALYTICS INC', '500 Boylston St Fl 12, Boston MA', 'finance@quillon.io'), None),
 ('E12', ('Marisol Bakery Wholesale', '2150 E 7th St, Los Angeles, CA 90021', 'orders@marisolbakery.com · bakery'),
         ('MARISOL BAKERY', '2150 East Seventh St, Los Angeles CA', 'pay@marisolbakery.com'),
         ('Marisol Bakery - Pasadena', '88 N Fair Oaks Ave, Pasadena, CA 91103', 'pasadena@marisolbakery.com')),
 ('E13', ('Ironclad Fasteners Corp.', '1800 W Fulton St, Chicago, IL 60612', 'quotes@ironcladfast.com · industrial bolts'),
         ('IRONCLAD FASTNERS CORP', '1800 West Fulton, Chicago IL 60612', 'ap@ironcladfast.com'), None),
 ('E14', ('Verdant Grove Landscaping', '640 Peachtree St NE, Atlanta, GA 30308', 'crew@verdantgrove.com · landscaping'),
         ('VERDANT GROVE LANDSCAPE SVCS', '640 Peachtree Street NE, Atlanta GA', 'billing@verdantgrove.com'), None),
 ('E15', ('Polaris Pediatrics', '300 Hillsborough St, Raleigh, NC 27603', 'office@polarispeds.com · pediatric clinic'),
         ('POLARIS PEDIATRICS PA', '300 Hillsborough Street, Raleigh NC 27603', 'claims@polarispeds.com'), None),
 ('E16', ('Tidewater Brewing Company', '1101 W 21st St, Norfolk, VA 23517', 'taproom@tidewaterbrew.com · brewery'),
         ('TIDEWATER BREWING CO', '1101 W. 21st Street, Norfolk VA', 'ap@tidewaterbrew.com'),
         ('Tidewater Brewing - Canning Line', '3300 Azalea Garden Rd, Norfolk, VA 23513', 'canning@tidewaterbrew.com')),
 ('E17', ('Sable Creek Vineyards', '4560 Silverado Trail, Napa, CA 94558', 'wine@sablecreek.com · winery'),
         ('SABLE CREEK VINEYARD LLC', '4560 Silverado Trl, Napa CA 94558', 'accounting@sablecreek.com'), None),
 ('E18', ('Kestrel Aerospace Components', '7700 E Pierce Ave, Wichita, KS 67210', 'rfq@kestrelaero.com · aircraft parts'),
         ('KESTREL AEROSPACE COMP', '7700 East Pierce Ave, Wichita KS', 'payables@kestrelaero.com'), None),
 ('E19', ('Lumen Street Lighting', '210 W 9th St, Kansas City, MO 64105', 'projects@lumenstreet.com · LED fixtures'),
         ('LUMEN ST LIGHTING', '210 West 9th Street, Kansas City MO', 'ap@lumenstreet.com'), None),
 ('E20', ('Oakhurst Veterinary Clinic', '915 Oakhurst Rd, Charleston, SC 29412', 'care@oakhurstvet.com · veterinary'),
         ('OAKHURST VET CLINIC', '915 Oakhurst Road, Charleston SC 29412', 'office@oakhurstvet.com'), None),
 ('E21', ('Granite Peak Outfitters', '120 E Broadway, Missoula, MT 59802', 'shop@granitepeakgear.com · outdoor retail'),
         ('GRANITE PEAK OUTFITTERS INC', '120 East Broadway, Missoula MT', 'ap@granitepeakgear.com'),
         ('Granite Peak Outfitters - Bozeman', '22 W Main St, Bozeman, MT 59715', 'bozeman@granitepeakgear.com')),
 ('E22', ('Copperline Electric', '4400 N 7th St, Phoenix, AZ 85014', 'service@copperline-electric.com · electrical contractor'),
         ('COPPERLINE ELEC', '4400 North 7th Street, Phoenix AZ', 'billing@copperline-electric.com'), None),
 ('E23', ('Wren & Abbott Legal', '1700 Market St, Philadelphia, PA 19103', 'intake@wrenabbott.law · law firm'),
         ('WREN ABBOTT LLP', '1700 Market Street Ste 2400, Philadelphia PA', 'accounts@wrenabbott.law'), None),
 ('E24', ('Saltmarsh Seafood Co.', '15 Fish Pier Rd, Gloucester, MA 01930', 'catch@saltmarshseafood.com · seafood distributor'),
         ('SALT MARSH SEAFOOD', '15 Fish Pier Road, Gloucester MA', 'ap@saltmarshseafood.com'),
         ('Saltmarsh Seafood - Boston market', '1 Fid Kennedy Ave, Boston, MA 02210', 'boston@saltmarshseafood.com')),
 ('E25', ('Brightloom Textiles', '600 S Main St, Greenville, SC 29601', 'mill@brightloom.com · textile mill'),
         ('BRIGHTLOOM TEXTILE MILLS', '600 South Main St, Greenville SC', 'ar@brightloom.com'), None),
 ('E26', ('Fernhill Senior Living', '2300 Fernhill Ave, Columbus, OH 43221', 'admissions@fernhillliving.com · senior care'),
         ('FERNHILL SR LIVING', '2300 Fernhill Avenue, Columbus OH', 'billing@fernhillliving.com'),
         ('Fernhill Senior Living - Dublin campus', '5800 Avery Rd, Dublin, OH 43016', 'dublin@fernhillliving.com')),
]
q = lambda s: "'" + s.replace("'", "''") + "'"
rows, n = [], 0
for eid, crm, bill, bill2 in E:
    for src, r in (('CRM', crm), ('BILLING', bill), ('BILLING', bill2)):
        if r is None: continue
        n += 1; rid = f"{'C' if src == 'CRM' else 'B'}{n:02d}"
        rows.append(f"({q(rid)}, {q(src)}, {q(r[0])}, {q(r[1])}, {q(r[2])}, {q(eid)})")
assert len(rows) == 60, len(rows)
sql = f"""-- 01: schema + 60 synthetic party records (fictional companies; gold ENTITY_ID is for grading only)
CREATE SCHEMA IF NOT EXISTS COCO_DEMOS.BLOCKED_ENTITY_MATCH COMMENT = 'Blocked semantic join: entity resolution demo';
USE SCHEMA COCO_DEMOS.BLOCKED_ENTITY_MATCH;
CREATE TABLE IF NOT EXISTS PARTY_RECORD (
  RECORD_ID STRING NOT NULL PRIMARY KEY, SOURCE STRING NOT NULL, NAME STRING NOT NULL,
  ADDRESS STRING NOT NULL, CONTACT STRING NOT NULL, ENTITY_ID STRING NOT NULL,
  RECORD_TEXT STRING AS (NAME || ' | ' || ADDRESS || ' | ' || CONTACT));
INSERT INTO PARTY_RECORD (RECORD_ID, SOURCE, NAME, ADDRESS, CONTACT, ENTITY_ID)
SELECT * FROM VALUES
{(',' + chr(10)).join(rows)}
WHERE NOT EXISTS (SELECT 1 FROM PARTY_RECORD);
"""
open('sql/01_schema_and_records.sql', 'w').write(sql)
print('records', len(rows))
