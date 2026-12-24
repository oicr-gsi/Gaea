# -*- coding: utf-8 -*-
"""
Created on Tue Dec  3 12:56:22 2024

@author: rjovelin
"""


# use this script to upload files to EGA inbox

import os
import argparse
import subprocess
import uuid
import sqlite3
import sys


def extract_credentials(credential_file):
    '''
    (str) -> dict
    
    Returns a dictionary with the database and EGA boxes credentials
    
    Parameters
    ----------
    - credential_file (str): Path to the file with the database and EGA box credentials
    '''
    
    D = {}            
    infile = open(credential_file)            
    for line in infile:
        if line.rstrip() != '':
            line = line.rstrip().split('=')
            D[line[0].strip()] = line[1].strip()
    infile.close()        
    return D


def connect_to_db(database):
    '''
    (str) -> sqlite3.Connection
    
    Returns a connection to SqLite database prov_report.db.
    This database contains information extracted from FPR
    
    Parameters
    ----------
    - database (str): Path to the sqlite database
    '''
    
    conn = sqlite3.connect(database)
    conn.row_factory = sqlite3.Row
    return conn


def show_tables(database):
    '''
    (str) -> list
    
    Returns a list of tables in the database
    
    Parameters
    ----------
    - database (str): Path to the database
    '''
    
    
    # check if table exists
    conn = sqlite3.connect(database)
    cur = conn.cursor()
    cur.execute("SELECT name FROM sqlite_master WHERE type='table';")
    tables = cur.fetchall()
    tables = [i[0] for i in tables]    
    conn.close()
    
    return tables


def create_table(database, table):
    '''
    (str, str) -> None
    
    Creates a table in database
    
    Parameters
    ----------
    - database (str): Name of the database
    - table (str): Table name
    '''

    column_types = ['VARCHAR(572)', 'TEXT', 'TEXT', 'VARCHAR(128)', 'VARCHAR(572)', 'VARCHAR(128)', 'VARCHAR(572)', 'VARCHAR(128)', 'VARCHAR(128)', 'VARCHAR(255)']
    column_names = ['alias', 'directory', 'filepath', 'filename', 'file_size', 'run_time', 'error', 'ega_box', 'status', 'project']
                    
    # define table format including constraints    
    table_format = ', '.join(list(map(lambda x: ' '.join(x), list(zip(column_names, column_types)))))

    # connect to database
    tables  = show_tables(database)
    if table not in tables:
        # connect to database
        conn = sqlite3.connect(database)
        cur = conn.cursor()
        cmd = 'CREATE TABLE {0} ({1})'.format(table, table_format)
        cur.execute(cmd)
        conn.commit()
        conn.close()
        
  
def get_file_size(file):
    '''
    (str) -> int

    Returns the file size

    Parameters
    ----------
    - file (str): File path
    '''
    
    file_size = int(subprocess.check_output('ls -l {0}'.format(file), shell=True).decode('utf-8').rstrip().split()[4])
    
    return file_size


def insert_data(database, table, data, column_names):
    '''
    (str, str, list, list) -> None
    
    Inserts data into the database table with column names 
    
    Parameters
    ----------
    - database (str): Path to the database file
    - table (str): Table in database
    - data (list): List of data to be inserted
    - column_names (list): List of table column names
    '''
       
    # connect to db
    conn = connect_to_db(database)
    
    # add data
    #vals = "(" + ','.join(["'%s'"] * len(data[0])) + ")"
    #conn.executemany('INSERT INTO {0} {1} VALUES {2}'.format(table, tuple(column_names), vals), data)
    
    vals = "(" + ','.join(["?"] * len(data[0])) + ")"
    mysql = 'INSERT INTO {0} {1} VALUES{2}'.format(table, tuple(column_names), vals)
    conn.executemany(mysql, data)
    conn.commit()
          
    conn.close()


def get_column_names(database, table):
    '''
    (str, str) -> list
    
    Returns a list of column headers in the database table
    
    Parameters
    ----------
    - database (str): Path to the sqlite database
    - table (str): Name of table in database
    '''

    conn = sqlite3.connect(database)
    cur = conn.cursor()
    cur.execute('select * from {0}'.format(table))
    columns = list(map(lambda x: x[0], cur.description))
    conn.close()

    return columns


def get_files_to_upload(files):
    '''
    (str) -> dict

    Returns a dictionary with files to upload
    
    Parameters
    ----------
    - files (str): Path to the 2 columns, tab-separated file with alias and file paths      
    '''
    
    D = {}
    
    infile = open(files)
    for line in infile:
        line = line.rstrip()
        if line:
            line = line.split('\t')
            alias = line[0]
            file = line[1]
            if alias in D:
                D[alias].append(file)
            else:
                D[alias] = [file]
    
    infile.close()
    return D



def count_uploading_files(database, table, box):
    '''
    (str, str, str) -> int
    
    Returns the number of files currently uploading for a given box
    
    Parameters
    ----------
    - database (str): Name of the database
    - table (str): Table storing the file information
    - box (str): EGA submission box
    '''
    
    conn = connect_to_db(database)
    data = conn.execute('SELECT * FROM {0} WHERE ega_box = \"{1}\" AND status = \"uploading\"'.format(table, box)).fetchall()
    conn.close()
    data = list(set(data))
    
    return len(data)



def collect_files(database, table, box, max_upload, uploading_files):
    '''
    (str, str, str, int, int) -> list
    
    Returns a list of dictionaries of files to upload
    
    Parameters
    ----------
    - database (str): Name of the database
    - table (str): Name of table in database
    - box (str): Submission box
    - max_uploads (int): Maximum number of files to upload at once
    - uploading_files (int): Number of files currently uploading
    '''

    conn = connect_to_db(database)
    data = conn.execute('SELECT * FROM {0} WHERE ega_box=\"{1}\" AND status = \"upload\"'.format(table, box)).fetchall()
    if data:
        m = int(max_upload) - int(uploading_files)
        if m < 0:
            m = 0
        data = data[:m]
    conn.close()

    return data    


def get_box_footprint(host, box, password):
    '''
    (str, str, str) -> int
    
    Returns the footprint of the data uploaded to the ega-box
    
    Parameters
    ----------
    - host (str): xfer host
    - box (str): EGA submission box
    - password (str): Password of the ega-box
    '''
    
    L = subprocess.check_output("ssh {0} \"lftp -u {1},{2} -e \\\"cd to-encrypt;ls -l;bye;\\\" sftp://inbox.ega-archive.org\"".format(host, box, password), shell=True).rstrip().decode('utf-8').split('\n')
    
    if len(L) == 1 and L[0] == '':
        footprint = 0
    else:
        for i in range(len(L)):
            L[i] = L[i].split()
            L[i] = int(L[i][4])
        footprint = sum(L)
    return footprint


def update_message_status(database, table, new_status, alias, box, file, column):
    '''
    (str, str, str, str, str, str, str) -> None
    
    Update the uploading status or the error message of the file with associated alias
    and box to the new status in the database table
    
    Parameters
    ----------
    - database (str): Name of the database
    - table (str): Name of table in database storing file information
    - new_status (str) Status of the file
    - alias (str): Unique identifier associated with the file
    - box (str): EGA submission box
    - file (str): Path to the file to be uploaded
    - column (str): Name of the column to update
    '''

    conn = connect_to_db(database)
    conn.execute('UPDATE {0} SET {1}=\"{2}\" WHERE alias=\"{3}\" AND ega_box=\"{4}\" AND filepath = \"{5}\";'.format(table, column, new_status, alias, box, file))
    conn.commit()
    conn.close()

   
def write_scripts(alias, file, box, workingdir, mem, run_time, host, database, credential_file, table):
    '''
    (str, str, str, str, int, int, str, str, str, str) -> None
        
    Write and launch qsubs to upload the files
        
    Parameters
    ----------
    - alias (str): Alias associated with the file
    - file (str): Path of the file to upload
    - box (str): EGA submission box (ega-box-xxx)
    - workingdir (str): Path to the workfing directory containing the job scripts 
    - mem (int): Job memory requirement
    - run_time (int): Job run time requirement
    - host (str): xfer host
    - database (str): Name of the submission database
    - credential_file (str): Path to the file contasining database and box credentials
    - table (str): Name of the table storing the file information
    '''
    
       
    credentials = extract_credentials(credential_file)
    box_pwd = credentials[box]
    
     
    if os.path.isdir(workingdir) == False:
        os.makedirs(workingdir, exist_ok=True)
    jobdir = os.path.join(workingdir, 'scripts')
    os.makedirs(jobdir, exist_ok=True)
    logdir = os.path.join(workingdir, 'log')
    os.makedirs(logdir, exist_ok=True)
    
    # write bash script
    filename = os.path.basename(file)
        
    upload_cmd = ['#!/usr/bin/env bash',
                  '#SBATCH --job-name={0}'.format(alias + '.upload.' + filename),
                  '#SBATCH --output={0}/%x_%j.out'.format(logdir),
                  '#SBATCH --error={0}/%x_%j.err'.format(logdir),
                  '#SBATCH -p prod',
                  '#SBATCH --time={0}:00:00'.format(run_time),
                  '#SBATCH --mem={0}G'.format(mem),
                  "ssh {0} \"lftp -u {1},{2} -e \\\"cd to-encrypt;mput {3};bye;\\\" sftp://inbox.ega-archive.org\"".format(host, box, box_pwd, file)
                  ] 
                         
    
    bashscript1 = os.path.join(jobdir, alias + '.' + filename + '.upload.sh')
    with open(bashscript1, 'w') as newfile:
        newfile.write('\n'.join(upload_cmd))
    
    # update status to uploading
    update_message_status(database, table, 'uploading', alias, box, file, 'status')
    # update error message
    update_message_status(database, table, 'NULL', alias, box, file, 'error')         
    
       
    # launch check upload job
    checkcmd = ['#!/usr/bin/env bash',
                '#SBATCH --job-name={0}'.format(alias + '.checkupload.' + filename),
                '#SBATCH --output={0}/%x_%j.out'.format(logdir),
                '#SBATCH --error={0}/%x_%j.err'.format(logdir),
                '#SBATCH -p prod',
                '#SBATCH --time={0}:00:00'.format(run_time),
                '#SBATCH --mem={0}G'.format(mem),
                'module load ega-upload; \
                 egaUpload check_upload -w {0} -b {1} -f {2} -db {3} -t {4} -a {5}'.format(workingdir, box, file, database, table, alias)
                 
                 ]
   
    bashscript2 = os.path.join(jobdir, alias + '.' + filename + '.check_upload.sh')
    with open(bashscript2, 'w') as newfile:
        newfile.write('\n'.join(checkcmd) + '\n')
    
    
    launchcmd = ['#!/usr/bin/env bash',
                 'set -euo pipefail',
                 'jid1=$(sbatch --parsable {0})'.format(bashscript1),
                 'sbatch --dependency=afterok:"${{jid1}}" {0})'.format(bashscript2)
                 ]              

    launchscript = os.path.join(jobdir, alias + '.' + filename + '.launch_jobs.sh')
    with open(launchscript, 'w') as newfile:
        newfile.write('\n'.join(launchcmd) + '\n')

    exit_code = subprocess.run(['bash', launchscript], check=True).returncode
    
    if exit_code != 0:
         # record error message, reset status same uploading --> upload
         # update status uploading -- > upload
         update_message_status(database, table, 'upload', alias, box, file, 'status')
         # update error message
         update_message_status(database, table, 'Could not launch upload jobs', alias, box, file, 'error')
 
    
 


def get_most_recent_log(logdir):
    '''
    (str) -> tuple

    Returns the most recent error and out logs in logdir if they exist

    Parameters
    ----------
    - logdir (str): Path to the log directory     
    '''
    
    logfiles = [os.path.join(logdir, i) for i in os.listdir(logdir) if 'upload' in i and 'checkupload' not in i]
    if logfiles:
        D = {}
        for i in logfiles:
            jobnum = os.path.basename(i)
            jobnum = jobnum[:jobnum.rfind('.')]
            jobnum = int(jobnum[jobnum.rfind('_') + 1:])
            if jobnum in D:
                D[jobnum].append(i)
                D[jobnum].sort()
            else:
                D[jobnum] = [i]
        # sort the job numbers
        jobs = sorted(list(D.keys()))
        # get the latest upload job
        latest = jobs[-1]
        # get the latest out and error log files
        errorlog, outlog = D[latest]
        return errorlog, outlog
    else:
        return '',''
    

def check_logfiles(outlog, errorlog):
    '''
    (str, str) -> str
    
    Returns the content of the error and out logs
    
    Parameters
    ----------
    - outlog (str): Path to the out log
    - errorlog (str): Path to the error log
    '''
    
    infile = open(outlog)
    # skip header
    header = []
    line = infile.readline()
    assert line.startswith('=')
    header.append(line)
    for line in infile:
        if line.startswith('='):
            header.append(line)
            break
        else:
            header.append(line)
    
    content_out = infile.read().strip()
    infile.close()
    
    infile = open(errorlog)
    content_err = infile.read().rstrip()
    infile.close()
    
    if content_err or content_out:
        content = ';'.join([content_out, content_err])
    else:
        content = ''
        
    return content
        


def get_job_exit_status(jobnum):
    '''
    (int) -> str
    
    Returns the exit code and the job status of a job number after it finished running 
    ('0' indicates a normal, error-free run and '1' or another value inicates an error)
    
    Parameters
    ----------
    - jobnum (int): Job number
    '''
    
    try:
        # make it parsable pipe-delimited, remove header and show only jobid, exit code and state
        content = subprocess.check_output('sacct -j {0} -P -n --format=JobId,State,ExitCode'.format(jobnum), shell=True).decode('utf-8').rstrip().split('\n')
    except:
        content = ''
            
    # check exit code and job status    
    status, exit_code = [], []    
    if content == '':
        exit_status = 1
        error_message = 'cannot check job'        
    else:
        for i in content:
            i = i.split('|')
            status.append(i[1])
            exit_code.append(int(i[2].split(':')[0]))
        
    if all(map(lambda x: x =='COMPLETED', status)) and all(map(lambda x: x == 0 , exit_code)):
        exit_status = list(set(exit_code))[0]
        error_message = list(set(status))[0]
    else:
        exit_status = 1
        error_message = ';'.join(list(set(exit_status)))
        
    return exit_status, error_message



def get_run_time(database, table, box, file, alias):
    '''
    (str, str, str, str, str) -> int
    
    Returns the run time allocated to the uploading job 
        
    Parameters
    ----------
    - database (str): Name of the database
    - table (str): Name of table in database storing file information
    - box (str): EGA submission box
    - file (str): File to upload
    - alias (str): Alias associated with the file
    '''
    
    conn = connect_to_db(database)
    data = conn.execute('SELECT * FROM {0} WHERE ega_box=\"{1}\" AND filepath = \"{2}\" AND alias = \"{3}\"'.format(table, box, file, alias)).fetchall()
    data = list(set(data))
    assert len(data) == 1
    conn.close()
    
    runtime = int(data[0]['run_time'])
    
    return runtime



def add_file_info(args):
    '''
    (str, str, str, str) -> None

    Add file information in the database table

    Parameters
    ----------
    - files_to_upload (str): Path to the list of files to upload
    - database (str): Path to the sqlite database
    - table (str): Name of table in database storing file information
    - box (str): ega-box of interest
    - workingdir (str): Working directory where subdirctories and qsubs are written
    - credential_file (str): Path to the file containing the database and EGA passwords
    - project (str): Name of the study/project
    '''

    # create table if it doesn't exist
    if os.path.isfile(args.database) == False:
        create_table(args.database, args.table)

    # get the files to upload
    files = get_files_to_upload(args.files_to_upload)

    # make a list of data to insert in the database
    newdata = []
       
    # get the column names
    column_names = get_column_names(args.database, args.table)
       
    for alias in files:
        for file in files[alias]:
            # get the file size
            assert os.path.isfile(file)
            file_size = get_file_size(file)
            filename = os.path.basename(file)
            filedir = os.path.join(args.workingdir, str(uuid.uuid4()))
            status = 'upload'
            error = 'NULL'
            runtime = str(args.runtime)
            newdata.append((alias, filedir, file, filename, str(file_size), runtime, error, args.box, status, args.project))        
    
    # add data
    insert_data(args.database, args.table, newdata, column_names)

                 
def upload_files(args):
    '''
    (str, str, int, str, str, str, int, int) -> None
      
    Upload files to the submission box 
    
    Parameters
    ----------
    - credential_file (str): File with database credentials
    - host (str): xfer host used to upload the files
    - mem (int): Memory allocated to uploading files
    - box (str): EGA submission box
    - table (str): Table storing the file information in the database
    - database (str): Name of the database
    - max_upload (int): Maximum number of co-occuring uploads
    - quota (int): Maximum footprint allowed in the submission box
    '''
    
    # parse credentials and get password
    credentials = extract_credentials(args.credential_file)
    box_pwd = credentials[args.box]
    
    # get the files to upload
    # count the number of uploading files
    uploading_files = count_uploading_files(args.database, args.table, args.box)
    files = collect_files(args.database, args.table, args.box, args.max_upload, uploading_files)
    
    # check if files are ready for upload
    if files:
        # get the footprint on the box
        footprint = get_box_footprint(args.host, args.box, box_pwd)
        # convert to terabytes
        footprint = footprint / 1e12
        # get the size of the data to upload
        upload_size = sum([int(i['file_size']) for i in files]) / 1e12
    
        # check if uploading is below the allowed quota
        if footprint + upload_size < args.quota:
            # can upload. write job scripts. launch jobs
            for i in files:
                alias = i['alias']
                workingdir = i['directory']
                filepath = i['filepath']
                run_time = i['run_time']
                write_scripts(alias, filepath, args.box, workingdir, args.mem, run_time, args.host, args.database, args.credential_file, args.table)





def check_upload_files(args):
    '''
    (str, str, str, str, str, str) -> None
    
    Check that file was successfully uploaded
       
    Parameters
    ----------
    - box (str): EGA submission box
    - database (str): Name of the database
    - table (str): Table storing the file information in the database
    - alias (str): Unique identifier associated with file
    - file (str): Pato the file to upload
    - workingdir (str): Path to the working directory containing logs and qsubs
    '''
    
    # set up boolean to be updated if uploading is not complete
    uploaded = True
    
    # get the log directory
    logdir = os.path.join(args.workingdir, 'log')
    # get the most recent logfiles
    errorlog, outlog = get_most_recent_log(logdir)

    # check the out logs for each file
    if outlog and errorlog:
        content = check_logfiles(outlog, errorlog)
        if content:
            uploaded = False
            exit_code = '1'
            error_message = content
            
        # get the jobnumber
        jobnum = os.path.basename(outlog)
        jobnum = jobnum[:jobnum.rfind('.')]
        jobnum = int(jobnum[jobnum.rfind('_') + 1:])
        exit_code, error_message = get_job_exit_status(jobnum)
        if exit_code != 0:
            uploaded = False
    else:
        exit_code = 1
        error_message = 'cannot check log files'
        uploaded = False
    
    if uploaded:
        # update status uploading --> uploaded
        update_message_status(args.database, args.table, 'uploaded', args.alias, args.box, args.file, 'status')
        # update error message
        update_message_status(args.database, args.table, '', args.alias, args.box, args.file, 'error')
    else:
        # update status uploading -- > upload
        update_message_status(args.database, args.table, 'upload', args.alias, args.box, args.file, 'status')
        # update error message
        update_message_status(args.database, args.table, error_message, args.alias, args.box, args.file, 'error')
        # increase running time in hours
        runtime = get_run_time(args.database, args.table, args.box, args.file, args.alias)
        new_runtime = runtime + 5
        update_message_status(args.database, args.table, new_runtime, args.alias, args.box, args.file, 'run_time')



def view_data(args):
    '''
    (str, str, list | None, list | None, list | None, list | None, list | None)
    
    Extracts and prints records from the database filered by box, project, alias, file and status if provided.
        
    Parameters
    ----------    
    - database (str): Path to the EGA submission database
    - table (str): Table storing the file information in the database
    - boxes (list | None): list of EGA submission boxes
    - projects (list | None): list of projects
    - statuses (list | None): list of status
    - aliases (list | None): list of aliases
    - files (list | None): list of files
    '''
    
    
    # get table columns
    columns = get_column_names(args.database, args.table)
    # get data    
    conn = connect_to_db(args.database)
    data = conn.execute('SELECT * FROM {0}'.format(args.table)).fetchall()
    
    if args.projects:
        projects = list(map(lambda x: x.lower(), args.projects))
        data = [i for i in data if i['project'] and i['project'].lower() in projects]
    if args.boxes:
        boxes = list(map(lambda x: x.lower(), args.boxes))
        data = [i for i in data if i['ega_box'].lower() in boxes]
    if args.statuses:
        status = list(map(lambda x: x.lower(), args.statuses))
        data = [i for i in data if i['status'].lower() in status]    
    if args.aliases:
        aliases = list(map(lambda x: x.lower(), args.aliases))
        data = [i for i in data if i['alias'].lower() in aliases]    
    if args.files:
        files = list(map(lambda x: x.lower(), args.files))
        data = [i for i in data if i['filename'].lower() in files or i['filepath'].lower() in files]

    print('Retrieved {0} records'.format(len(data)))
    print('---------------------')
        
    if data:
        print('\t'.join(columns))
        for i in data:
            L = []
            for j in columns:
                if i[j]:
                    L.append(i[j])
                else:
                    L.append('NA')
            L = '\t'.join(L)
            print(L)
            print('--')
            


def update_records(args):
    '''
    (str, str, str | None, str | None, str | None, str | None, str | None, str, str, str) -> None
    
    Update a column in the database from old_value to new_value by filtering records 
    using alias, box, file, status and project
    

    Parameters
    ----------
    - database (str): Path to the EGA submission database
    - table (str): Table storing the file information in the database
    - box (str | None): EGA submission box
    - project (str | None): Project name
    - status (str | None): Status
    - alias (str | None): Alias
    - files (str | None): File name
    - column (str): Name of the column to update
    - old_value (str): Current value of the column to update
    - new_value (str): New value of the column to update
    '''


    # get table columns
    valid_columns = get_column_names(args.database, args.table)
    # get data    
    conn = sqlite3.connect(args.database)
    cur = conn.cursor()

    # check that field is valid
    if args.column not in valid_columns:
        sys.exit('{0} is not a valid column: {1}'.format(args.column, ';'.join(valid_columns)))

    if args.old_value == 'None':
        condition = ' WHERE {0} IS NULL'.format(args.column)
    else:
        condition = ' WHERE {0} =\"{1}\"'.format(args.column, args.old_value)
    
    L = [args.project, args.box, args.status, args.alias, args.file]
    column_filters = ['project', 'ega_box', 'status', 'alias', 'file']
    for i in range(len(L)):
        if L[i]:
            condition = condition + ' AND {0} = \"{1}\"'.format(column_filters[i], L[i])
             
    cmd = 'SELECT * FROM {0}'.format(args.table) + condition + ';'        
    data = cur.execute(cmd).fetchall()
    message = 'Found {0} records'.format(len(data)) + condition
    print(message)
    if data:
        proceed = input("Update records? (yes or no): ")
        if proceed == 'yes':
            update_cmd = 'UPDATE {0} SET {1} = \"{2}\"'.format(args.table, args.column, args.new_value)
            update_cmd = update_cmd + condition
            cur.execute(update_cmd)
            conn.commit()
    
        ### check that changes have been made by querying the database
        new_condition = ' WHERE {0} =\"{1}\"'.format(args.column, args.new_value)
        for i in range(len(L)):
            if L[i]:
                new_condition = new_condition + ' AND {0} = \"{1}\"'.format(column_filters[i], L[i])
        cmd = 'SELECT * FROM {0}'.format(args.table) + new_condition + ';'        
        data = cur.execute(cmd).fetchall()
        a = [i[valid_columns.index(args.column)] for i in data]
        b = list(set(a))
        if len(b) == 1 and b[0] == args.new_value:
            print('Success. Updated {0} records with {1} --> {2}'.format(len(a), args.old_value, args.new_value))
        else:
            print('Warning. Could not update {0} --> {1}'.format(args.old_value, args.new_value))
        
    conn.close()
    


if __name__ == '__main__':

    # create top-level parser
    parser = argparse.ArgumentParser(prog = 'ega_upload_files.py', description='A script to generate qsubs to upload files to the EGA inbox')
    subparsers = parser.add_subparsers(help='sub-command help', dest='subparser_name')
    
    # add files to database 
    file_parser = subparsers.add_parser('add_files', help="Add files info to the database")
    file_parser.add_argument('-f', '--files', dest='files_to_upload', help='Path to the file containing the list of files to upload. The input file is a 2-column tab separated table with alias and file path', required=True)
    file_parser.add_argument('-db', '--database', dest='database', default = '/.mounts/labs/gsiprojects/gsi/Data_Transfer/Release/PROJECTS/EGA/Submission_Tools/EGA_upload_database/EGA_uploads.db', \
                             help='Path to the EGA submission database. Default is /.mounts/labs/gsiprojects/gsi/Data_Transfer/Release/PROJECTS/EGA/Submission_Tools/EGA_upload_database/EGA_uploads.db')
    file_parser.add_argument('-t', '--table', dest='table', default = 'ega_uploads', help='Table storing the file information in the database. Default is ega_uploads')
    file_parser.add_argument('-w', '--workingdir', dest='workingdir', 
                             default = '/scratch2/groups/gsi/bis/EGA_Submissions',
                             help='Path to the working directory where subdirectories qnd qsubs are written. Default is /scratch2/groups/gsi/bis/EGA_Submissions')
    file_parser.add_argument('-b', '--box', dest='box', help='EGA submission box', required=True)
    
    file_parser.add_argument('-r', '--runtime', dest='runtime', default = 24, help='Run time in hours allocated to the file upload. Default is 15 hours')
    file_parser.add_argument('-p', '--project', dest='project', help='Name of the study or project', required=True)
    file_parser.set_defaults(func=add_file_info)

    # upload parser
    upload_parser = subparsers.add_parser('upload_files', help="Launch jobs for uploading files")
    upload_parser.add_argument('-c', '--credential_file', dest='credential_file', help='File with database credentials', required=True)
    upload_parser.add_argument('-hs', '--host', dest='host', default = 'xfer.hpc.oicr.on.ca', help='xfer host used to upload the files. Default is xfer.hpc.oicr.on.ca')
    upload_parser.add_argument('-m', '--mem', dest='mem', default='10', help='Memory allocated to uploading files. Default is 10G')
    upload_parser.add_argument('-b', '--box', dest='box', help='EGA submission box', required=True)
    upload_parser.add_argument('-t', '--table', dest='table', default = 'ega_uploads', help='Table storing the file information in the database. Default is ega_uploads')
    upload_parser.add_argument('-db', '--database', dest='database', default = '/.mounts/labs/gsiprojects/gsi/Data_Transfer/Release/PROJECTS/EGA/Submission_Tools/EGA_upload_database/EGA_uploads.db', \
                             help='Path to the EGA submission database. Default is /.mounts/labs/gsiprojects/gsi/Data_Transfer/Release/PROJECTS/EGA/Submission_Tools/EGA_upload_database/EGA_uploads.db')
    upload_parser.add_argument('-mx', '--max', dest='max_upload', default = 4, help='Maximum number of co-occuring uploads. Default is 4')
    upload_parser.add_argument('-q', '--quota', dest='quota', default = 8, help='Maximum footprint allowd in the submission box. Default is 8T')
    upload_parser.set_defaults(func=upload_files)

    # check upload parser
    check_parser = subparsers.add_parser('check_upload', help="Check upload succeess")
    check_parser.add_argument('-w', '--workingdir', dest='workingdir', help='Directory used for the submission and containing the qsubs and log directory', required=True)
    check_parser.add_argument('-db', '--database', dest='database', default = '/.mounts/labs/gsiprojects/gsi/Data_Transfer/Release/PROJECTS/EGA/Submission_Tools/EGA_upload_database/EGA_uploads.db', \
                             help='Path to the EGA submission database. Default is /.mounts/labs/gsiprojects/gsi/Data_Transfer/Release/PROJECTS/EGA/Submission_Tools/EGA_upload_database/EGA_uploads.db')
    check_parser.add_argument('-t', '--table', dest='table', default = 'ega_uploads', help='Table storing the files for upload')
    check_parser.add_argument('-b', '--box', dest='box', help='EGA submission box', required=True)
    check_parser.add_argument('-a', '--alias', dest='alias', help='Alias of the file to upload', required=True)
    check_parser.add_argument('-f', '--file', dest='file', help='Path to the file to upload', required=True)
    check_parser.set_defaults(func=check_upload_files)


    # view database
    view_parser = subparsers.add_parser('view', help="View data")
    view_parser.add_argument('-db', '--database', dest='database', default = '/.mounts/labs/gsiprojects/gsi/Data_Transfer/Release/PROJECTS/EGA/Submission_Tools/EGA_upload_database/EGA_uploads.db', \
                             help='Path to the EGA submission database. Default is /.mounts/labs/gsiprojects/gsi/Data_Transfer/Release/PROJECTS/EGA/Submission_Tools/EGA_upload_database/EGA_uploads.db')
    view_parser.add_argument('-t', '--table', dest='table', default = 'ega_uploads', help='Table storing the file information in the database. Default is ega_uploads')
    view_parser.add_argument('-b', '--boxes', dest='boxes', nargs = '*', help='White space seprated list of EGA submission boxes')
    view_parser.add_argument('-p', '--projects', dest='projects', nargs = '*', help='White space separated list projects')
    view_parser.add_argument('-s', '--statuses', dest='statuses', nargs = '*', help='White space separated list of status')
    view_parser.add_argument('-a', '--aliases', dest='aliases', nargs = '*', help='White space separated list of aliases')
    view_parser.add_argument('-f', '--files', dest='files', nargs = '*', help='White space separated list of files')
    view_parser.set_defaults(func=view_data)
    
    # update database
    update_parser = subparsers.add_parser('update', help="Update specific column")
    update_parser.add_argument('-db', '--database', dest='database', default = '/.mounts/labs/gsiprojects/gsi/Data_Transfer/Release/PROJECTS/EGA/Submission_Tools/EGA_upload_database/EGA_uploads.db', \
                             help='Path to the EGA submission database. Default is /.mounts/labs/gsiprojects/gsi/Data_Transfer/Release/PROJECTS/EGA/Submission_Tools/EGA_upload_database/EGA_uploads.db')
    update_parser.add_argument('-t', '--table', dest='table', default = 'ega_uploads', help='Table storing the file information in the database. Default is ega_uploads')
    update_parser.add_argument('-b', '--box', dest='box', help='Name of ega-box')
    update_parser.add_argument('-p', '--project', dest='project', help='Project name')
    update_parser.add_argument('-s', '--status', dest='status', help='Upload status')
    update_parser.add_argument('-a', '--alias', dest='alias', help='Value of alias')
    update_parser.add_argument('-f', '--file', dest='file', help='File name')
    update_parser.add_argument('-c', '--column', dest='column', help='Column to update', required = True)
    update_parser.add_argument('-o', '--oldvalue', dest='old_value', help='Current value of the column to update', required = True)
    update_parser.add_argument('-n', '--newvalue', dest='new_value', help='New value of the column to update', required = True)
    update_parser.set_defaults(func=update_records)
    
    # get arguments from the command line
    args = parser.parse_args()
    # pass the args to the default function
    args.func(args)
    

