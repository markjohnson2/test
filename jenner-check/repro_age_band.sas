/* Simulated cases, one per age 0 to 59, same variable names as cases_5to11_18to49.sas */
data cases;
  do incident_id = 1 to 60;
    age = incident_id - 1;
    output;
  end;
run;

/* As written: the second branch starts at 12 but is labelled 18 to 49 */
data cases_as_written;
  set cases;
  length age_new $20.;
  if age >= 5 and age =< 11 then age_new = '5 to 11';
  else if age >= 12 and age <= 49 then age_new = '18 to 49';
run;

/* With the band starting at 18 */
data cases_fixed;
  set cases;
  length age_new $20.;
  if age >= 5 and age =< 11 then age_new = '5 to 11';
  else if age >= 18 and age <= 49 then age_new = '18 to 49';
run;

proc sql;
  title 'As written';
  select age_new, count(incident_id) as n,
         count(incident_id) / 4428873 * 100000 as rate_per_100k format=8.4
  from cases_as_written where age_new ne '' group by age_new;
  title 'Band starting at 18';
  select age_new, count(incident_id) as n,
         count(incident_id) / 4428873 * 100000 as rate_per_100k format=8.4
  from cases_fixed where age_new ne '' group by age_new;
quit;
