import csv
departments=["Engineering","HR","Finance","Sales","Operations","Support"]
titles=["Analyst","Engineer","Manager","Executive","Specialist"]
locations=["Hyderabad","Bengaluru","Chennai","Pune","Mumbai"]
def make_row(i,operation,event_timestamp):
    return {"employee_id":200000+i,"employee_name":f"Employee {i}","email":f"employee{i}@example.com","department":departments[i%6],"job_title":titles[i%5],"location":locations[i%5],"manager_id":300000+(i%100),"hire_date":f"20{18+(i%8)}-{(i%12)+1:02d}-{(i%28)+1:02d}","salary":400000+(i%50)*20000,"employment_status":"On Leave" if i%20==0 else "Active","operation":operation,"event_timestamp":event_timestamp}
def write_csv(path,rows):
    with open(path,"w",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=list(rows[0].keys()));writer.writeheader();writer.writerows(rows)
    print(path);print("Rows written:",len(rows))
day1=[]
for i in range(1,10001):
    row=make_row(i,"INSERT","2026-01-01 09:00:00")
    if i<=10: row["employee_name"]=""
    elif i<=18: row["department"]=""
    elif i<=23: row["salary"]=-1000
    elif i<=26: row["location"]=""
    day1.append(row)
day1.extend(day1[:100])
write_csv("/Volumes/workspace/hr_bronze/landing_files/employees_day1.csv",day1)
day2=[]
for i in range(1001,1101):
    row=make_row(i,"UPDATE","2026-01-02 09:00:00");row["department"]="Engineering";row["location"]="Hyderabad";row["salary"]+=50000;row["employment_status"]="Active";day2.append(row)
for i in range(10001,10101):
    row=make_row(i,"INSERT","2026-01-02 09:00:00");row["employment_status"]="Active";day2.append(row)
for i in range(1101,1151):
    row=make_row(i,"DELETE","2026-01-02 09:00:00");row["employment_status"]="Active";day2.append(row)
write_csv("/Volumes/workspace/hr_bronze/landing_files/employees_day2.csv",day2)
